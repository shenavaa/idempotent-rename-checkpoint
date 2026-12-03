// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Serializes publication of one basename by cooperating managers on a shared POSIX mount.
 *
 * <p>The reservation is a hard link rather than an empty file, because LINK and UNLINK lose their
 * replies on the filesystems this project targets just as RENAME does (the reference reproduction
 * measured more lost unlink replies than lost rename replies). An empty marker carries no identity,
 * so a lost reply is indistinguishable from contention: a lost CREATE reply would wedge a filename
 * and a lost UNLINK reply would report a failed write after the data was already published.
 *
 * <p>Instead a writer creates a private {@code .claim} file, reads its inode, and links that claim
 * to the shared {@code .lock} name. The link makes the reservation carry the claim's inode, so:
 *
 * <ul>
 *   <li>a lost LINK reply answers EEXIST on retransmission, and the writer recognizes its own
 *       inode behind the marker instead of mistaking it for another writer's reservation;
 *   <li>a lost UNLINK reply answers ENOENT, and the writer confirms the release by the marker
 *       being absent, or already carrying a <em>different</em> inode (a later owner's claim);
 *   <li>the claim keeps the inode allocated for as long as the reservation is held, so it cannot
 *       be recycled underneath this comparison.
 * </ul>
 *
 * <p>Evidence is still required: without a readable inode, or with the marker demonstrably still
 * holding this writer's own inode, the operation fails rather than guess. This writer applies no
 * timeout of its own, and a paused writer on a reachable client keeps its reservation.
 *
 * <p><b>Dead owners.</b> A writer that dies between linking and releasing leaves its pair behind,
 * and the next writer of that filename (after a restart, the very next micro-batch) cannot
 * proceed. The claim therefore records who wrote it, and the writer keeps an exclusive advisory
 * lock ({@code fcntl}, through {@link FileChannel#tryLock()}) on its claim while it holds the
 * reservation. A later writer may take over the reservation only when all of the following hold:
 * the holder's claim names the same Spark query as the new writer, the holder recorded that it
 * held such a lock, the filesystem is one whose locks are arbitrated for all of its clients, and
 * taking the holder's lock succeeds. The filesystem decides whether the holder is alive: a dead
 * process loses its lock when the kernel closes its descriptors, and a client the server can no
 * longer reach loses it when its NFSv4 lease expires. A paused writer on a reachable client keeps
 * it. There is no client-side timeout, and a writer without a Spark identity (an operator tool, a
 * test) neither takes over nor can be taken over.
 *
 * <p>A free lock is therefore proof that the process is dead <em>or</em> that the server gave up
 * on its client. In the second case the old writer may still be running, cut off from the
 * filesystem. It cannot be stopped from here, and a rename it already sent can still be applied.
 * What this class does for it is narrower and best effort: before unlinking, it checks that the
 * marker is still its own, and if not it leaves the marker alone and fails its write. A stale
 * client lookup cache can defeat that check.
 *
 * <p>The takeover runs while holding the dead owner's lock, which also serializes competing
 * takeovers. Within one JVM a claim that this process has locked is never opened again; see
 * {@link Mount#read}.
 */
final class CheckpointRenameGuard implements Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(CheckpointRenameGuard.class);
  private static final Mount LOCAL = new Mount();
  private static final String CLAIM_HEADER = "idempotent-rename-claim v1";
  private static final String CLAIM_FOOTER = "end";
  private static final Set<String> UNPROVEN_TYPES_WARNED = ConcurrentHashMap.newKeySet();

  private final Mount mount;
  private final Path marker;
  private final Path claim;
  private final Long inode;
  private final Closeable lock;
  private boolean released;

  private CheckpointRenameGuard(Mount mount, Path marker, Path claim, Long inode, Closeable lock) {
    this.mount = mount;
    this.marker = marker;
    this.claim = claim;
    this.inode = inode;
    this.lock = lock;
  }

  /**
   * Who is writing. {@code queryId} is Spark's persistent streaming query id (the same across
   * restarts); {@code runId} changes on every start and is recorded for diagnosis only. A writer
   * with a null {@code queryId} is anonymous: it never takes over a reservation and is never taken
   * over.
   */
  record Owner(String queryId, String runId, String host, long pid) {
    static final Owner ANONYMOUS = new Owner(null, null, null, -1);
  }

  /** The filesystem calls a reservation needs, overridden by tests to lose replies like NFS. */
  static class Mount {
    void createFile(Path file) throws IOException {
      Files.createFile(file); // atomic CREATE_NEW, not an exists()-then-create sequence
    }

    void createLink(Path link, Path existing) throws IOException {
      Files.createLink(link, existing); // atomic; EEXIST is the only "already taken" answer
    }

    void delete(Path file) throws IOException {
      Files.delete(file);
    }

    void write(Path file, byte[] content) throws IOException {
      Files.write(file, content, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    /**
     * Null when this process itself holds a lock on {@code file}. POSIX drops every fcntl lock a
     * process has on a file as soon as it closes <em>any</em> descriptor for that file, so reading
     * a claim this JVM has locked would silently unlock it and make a live owner look dead to
     * every other process.
     */
    byte[] read(Path file) throws IOException {
      Object identity = identityOf(file);
      synchronized (stripeFor(identity)) {
        if (HELD_BY_THIS_PROCESS.containsKey(identity)) return null;
        return Files.readAllBytes(file);
      }
    }

    /**
     * Whether a free lock on {@code file} proves that its owner is gone. That needs locks that are
     * arbitrated for every client of the filesystem: NFSv4, where a lock is server state (nfs(5)
     * lists {@code nolock} and {@code local_lock} as options for NFS versions 2 and 3 only), or a
     * filesystem that only one host can mount. NFSv3 ("nfs") is excluded because its locks may be
     * local to one client, and an unrecognized type because nothing is known about it.
     */
    boolean locksProveLiveness(Path file) {
      String type = fileSystemType(file);
      return type != null && (CLIENT_SPANNING_LOCKS.contains(type) || SINGLE_HOST.contains(type));
    }

    /** Lower-case type of the filesystem holding {@code file}, such as nfs4; null when unknown. */
    String fileSystemType(Path file) {
      Path directory = file.toAbsolutePath().getParent();
      if (directory == null) return null;
      String known = TYPES.get(directory);
      if (known != null) return known;
      try {
        String type = Files.getFileStore(directory).type().toLowerCase(Locale.ROOT);
        TYPES.put(directory, type);
        return type;
      } catch (IOException | RuntimeException e) {
        LOG.debug("Cannot determine the filesystem type of {}", directory, e);
        return null;
      }
    }

    private static final Set<String> CLIENT_SPANNING_LOCKS = Set.of("nfs4");
    private static final Set<String> SINGLE_HOST = Set.of(
        "ext2", "ext3", "ext4", "xfs", "btrfs", "zfs", "f2fs", "tmpfs", "overlay", "apfs", "hfs", "ufs");
    private static final Map<Path, String> TYPES = new ConcurrentHashMap<>();

    /** Claims this process holds an advisory lock on, by file identity. See {@link #read}. */
    private static final Map<Object, ClaimLock> HELD_BY_THIS_PROCESS = new ConcurrentHashMap<>();
    private static final Object[] STRIPES = new Object[64];

    static {
      for (int i = 0; i < STRIPES.length; i++) STRIPES[i] = new Object();
    }

    /** Serializes "is it ours?" with "open it" for one file without serializing unrelated commits. */
    private static Object stripeFor(Object identity) {
      return STRIPES[(identity.hashCode() & 0x7fffffff) % STRIPES.length];
    }

    private static Object identityOf(Path file) throws IOException {
      Object key = Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).fileKey();
      return key != null ? key : file.toAbsolutePath().normalize();
    }

    /** Regular files in {@code directory} named {@code prefix}*{@code suffix}. */
    List<Path> siblings(Path directory, String prefix, String suffix) throws IOException {
      List<Path> found = new ArrayList<>();
      try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
        for (Path p : entries) {
          String name = p.getFileName().toString();
          if (name.startsWith(prefix) && name.endsWith(suffix)
              && Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) {
            found.add(p);
          }
        }
      }
      return found;
    }

    /**
     * An exclusive advisory lock on a claim. Content is written through the locked channel: on
     * POSIX, closing <em>any</em> descriptor for a file drops all of the process's fcntl locks on
     * it, so a separate write-and-close would silently release the lock.
     */
    interface ClaimLock extends Closeable {
      void write(byte[] content) throws IOException;
    }

    /**
     * Takes an exclusive advisory lock on {@code file} without waiting. Returns null when another
     * live process, or this JVM, holds it. Throws when the mount cannot lock at all; callers treat
     * that as "unknown", never as "free". A file this process has already locked is never opened
     * again, for the reason given at {@link #read}.
     */
    ClaimLock tryLock(Path file) throws IOException {
      Object identity = identityOf(file);
      synchronized (stripeFor(identity)) {
        if (HELD_BY_THIS_PROCESS.containsKey(identity)) return null; // alive: it is this process
        FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE);
        FileLock held;
        try {
          held = channel.tryLock();
        } catch (OverlappingFileLockException e) {
          channel.close();
          return null; // held elsewhere in this JVM: alive by definition
        } catch (IOException | RuntimeException e) {
          channel.close();
          throw e;
        }
        if (held == null) {
          channel.close();
          return null;
        }
        ClaimLock lock = new ClaimLock() {
          @Override
          public void write(byte[] content) throws IOException {
            channel.truncate(0);
            channel.write(java.nio.ByteBuffer.wrap(content), 0);
            channel.force(false);
          }

          @Override
          public void close() throws IOException {
            synchronized (stripeFor(identity)) {
              if (!HELD_BY_THIS_PROCESS.remove(identity, this)) return; // already released
              try {
                held.release();
              } finally {
                channel.close();
              }
            }
          }
        };
        HELD_BY_THIS_PROCESS.put(identity, lock);
        return lock;
      }
    }

    /** Null when the mount cannot report inode numbers, which disables lost-reply recovery. */
    Long inodeOf(Path file) {
      try {
        Object ino = Files.getAttribute(file, "unix:ino", LinkOption.NOFOLLOW_LINKS);
        return ino == null ? null : ((Number) ino).longValue();
      } catch (IOException | UnsupportedOperationException | SecurityException e) {
        return null; // includes "no such file", which is itself the answer the callers want
      }
    }
  }

  static CheckpointRenameGuard acquire(Path destination) throws IOException {
    return acquire(destination, LOCAL, Owner.ANONYMOUS);
  }

  static CheckpointRenameGuard acquire(Path destination, Mount mount) throws IOException {
    return acquire(destination, mount, Owner.ANONYMOUS);
  }

  static CheckpointRenameGuard acquire(Path destination, Owner owner) throws IOException {
    return acquire(destination, LOCAL, owner);
  }

  static CheckpointRenameGuard acquire(Path destination, Mount mount, Owner owner) throws IOException {
    // Bound the marker length even for a NAME_MAX-length destination. The parent scopes the hash.
    String prefix = ".checkpoint-rename-" + digestOf(destination.getFileName().toString());
    Path marker = destination.resolveSibling(prefix + ".lock");
    Path claim = destination.resolveSibling(prefix + "." + UUID.randomUUID() + ".claim");
    createClaim(mount, claim);
    Mount.ClaimLock lock = lockOwnClaim(mount, claim);
    Long inode;
    try {
      byte[] content = describe(owner, lock != null);
      if (lock != null) {
        lock.write(content); // through the locked channel; see ClaimLock
      } else {
        mount.write(claim, content);
      }
      inode = mount.inodeOf(claim);
      reserve(mount, destination, prefix, marker, claim, inode, owner);
    } catch (IOException | RuntimeException e) {
      closeQuietly(lock);
      discard(mount, claim); // a failed acquire must not leave a private claim behind
      throw e;
    }
    return new CheckpointRenameGuard(mount, marker, claim, inode, lock);
  }

  private static void createClaim(Mount mount, Path claim) throws IOException {
    try {
      mount.createFile(claim);
    } catch (FileAlreadyExistsException e) {
      // The name carries a UUID generated just above, so only this writer's own lost CREATE reply
      // can collide with it; the file is ours either way.
      LOG.warn("Reusing the private checkpoint claim {} after an unacknowledged create", claim, e);
    } catch (IOException e) {
      throw new IOException("Cannot create the private checkpoint claim " + claim, e);
    }
  }

  /** Null when the mount does not lock; the claim then says so and nobody may take it over. */
  private static Mount.ClaimLock lockOwnClaim(Mount mount, Path claim) {
    if (!mount.locksProveLiveness(claim)) {
      String type = String.valueOf(mount.fileSystemType(claim));
      if (UNPROVEN_TYPES_WARNED.add(type)) {
        LOG.warn("Advisory locks on filesystem type '{}' are not known to be shared by all of its "
            + "clients, so reservations in {} record no lock and are never taken over "
            + "automatically after a crash.", type, claim.getParent());
      }
      return null;
    }
    try {
      Mount.ClaimLock lock = mount.tryLock(claim);
      if (lock == null) {
        LOG.warn("Our fresh private claim {} is already locked; recording it as not held", claim);
      }
      return lock;
    } catch (IOException | RuntimeException e) {
      LOG.warn("Cannot lock the private checkpoint claim {}; if this writer dies, its reservation "
          + "cannot be taken over automatically", claim, e);
      return null;
    }
  }

  private static byte[] describe(Owner owner, boolean locked) {
    String text = CLAIM_HEADER + '\n'
        + "query=" + orDash(owner.queryId()) + '\n'
        + "run=" + orDash(owner.runId()) + '\n'
        + "host=" + orDash(owner.host()) + '\n'
        + "pid=" + owner.pid() + '\n'
        + "written=" + Instant.now() + '\n'
        + "lock=" + (locked ? "fcntl" : "none") + '\n'
        + CLAIM_FOOTER + '\n';
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private static String orDash(String s) {
    return s == null || s.isEmpty() ? "-" : s.replace('\n', ' ');
  }

  /** What a holder wrote into its claim; null unless the record is complete and well-formed. */
  record Claim(String queryId, String runId, String host, String pid, String written, boolean locked) {
    static Claim parse(byte[] content) {
      String[] lines = new String(content, StandardCharsets.UTF_8).split("\n", -1);
      if (lines.length < 3 || !CLAIM_HEADER.equals(lines[0])) return null;
      int end = lines.length - 1;
      while (end > 0 && lines[end].isEmpty()) end--;
      if (!CLAIM_FOOTER.equals(lines[end])) return null; // truncated or still being written
      String query = null, run = null, host = null, pid = null, written = null, lock = null;
      for (int i = 1; i < end; i++) {
        int eq = lines[i].indexOf('=');
        if (eq <= 0) return null;
        String key = lines[i].substring(0, eq), value = lines[i].substring(eq + 1);
        switch (key) {
          case "query" -> query = value;
          case "run" -> run = value;
          case "host" -> host = value;
          case "pid" -> pid = value;
          case "written" -> written = value;
          case "lock" -> lock = value;
          default -> { } // forward compatible
        }
      }
      return new Claim("-".equals(query) ? null : query, run, host, pid, written, "fcntl".equals(lock));
    }
  }

  private static void reserve(Mount mount, Path destination, String prefix, Path marker, Path claim,
      Long inode, Owner owner) throws IOException {
    for (int attempt = 0; ; attempt++) {
      IOException failure;
      try {
        mount.createLink(marker, claim);
        return;
      } catch (IOException e) {
        failure = e;
      }
      Evidence held = confirm(mount, marker, inode);
      if (held != null) {
        LOG.warn("Checkpoint reservation {} for {} was established although the link failed ({}); "
            + "continuing as its owner.", marker, destination, held, failure);
        return;
      }
      if (!(failure instanceof FileAlreadyExistsException)) {
        throw new IOException("Cannot establish checkpoint reservation " + marker, failure);
      }
      // Another writer's inode, so not evidence of an already-committed Spark batch either.
      String why = attempt > 0 ? "a live writer took it right after a takeover"
          : takeOver(mount, prefix, marker, claim, owner);
      if (why == null) {
        continue; // the dead owner's reservation is gone; link again, once
      }
      throw new IOException("Checkpoint rename already reserved for " + destination + " at "
          + marker + " (held by another writer's claim; " + why + ")", failure);
    }
  }

  /**
   * Removes a dead owner's reservation after proving death through its lock. Returns null when the
   * caller may link again, or the reason the reservation must be respected.
   */
  private static String takeOver(Mount mount, String prefix, Path marker, Path claim, Owner owner) {
    if (owner.queryId() == null) return "this writer has no query identity";
    Long holderInode = mount.inodeOf(marker);
    if (holderInode == null) return null; // released meanwhile; just link again
    Path holderClaim = findClaim(mount, marker.getParent(), prefix, holderInode);
    if (holderClaim == null) return "no claim found for its inode " + holderInode;
    Claim holder;
    try {
      byte[] content = mount.read(holderClaim);
      if (content == null) return "its owner is alive (lock held by this process)";
      holder = Claim.parse(content);
    } catch (IOException e) {
      LOG.debug("Cannot read the holder's claim {}", holderClaim, e);
      return "its claim " + holderClaim.getFileName() + " is unreadable";
    }
    if (holder == null || holder.queryId() == null) {
      return "its claim " + holderClaim.getFileName() + " carries no identity";
    }
    if (!holder.locked()) return "its owner recorded no lock, so liveness cannot be decided";
    if (!owner.queryId().equals(holder.queryId())) {
      return "it belongs to query " + holder.queryId() + ", not " + owner.queryId();
    }
    if (!mount.locksProveLiveness(holderClaim)) {
      return "locks on filesystem type '" + mount.fileSystemType(holderClaim)
          + "' are not known to be shared by all of its clients, so liveness cannot be decided";
    }
    Mount.ClaimLock deadOwnersLock;
    try {
      deadOwnersLock = mount.tryLock(holderClaim);
    } catch (IOException | RuntimeException e) {
      LOG.debug("Cannot probe the lock on {}", holderClaim, e);
      return "its owner's lock cannot be probed";
    }
    if (deadOwnersLock == null) return "its owner is alive (lock held)";
    try (deadOwnersLock) {
      // Holding the dead owner's lock excludes every other taker of this same reservation.
      if (!holderInode.equals(mount.inodeOf(marker))) return "the reservation changed hands meanwhile";
      try {
        mount.delete(marker);
      } catch (NoSuchFileException e) {
        LOG.debug("Dead owner's marker {} already gone", marker, e);
      } catch (IOException e) {
        if (holderInode.equals(mount.inodeOf(marker))) {
          LOG.warn("Could not remove the dead owner's reservation {}", marker, e);
          return "its marker could not be removed";
        }
        LOG.debug("Unlink of {} reported an error but took effect", marker, e);
      }
      LOG.warn("Took over checkpoint reservation {} from a dead writer of query {} (run {}, host {}, "
          + "pid {}, written {}); removing its claim {}.", marker, holder.queryId(), holder.runId(),
          holder.host(), holder.pid(), holder.written(), holderClaim.getFileName());
      discard(mount, holderClaim);
      return null;
    } catch (IOException e) {
      LOG.debug("Releasing the dead owner's lock on {} failed", holderClaim, e);
      return null;
    }
  }

  private static Path findClaim(Mount mount, Path directory, String prefix, Long inode) {
    if (directory == null) return null;
    try {
      for (Path candidate : mount.siblings(directory, prefix + ".", ".claim")) {
        if (inode.equals(mount.inodeOf(candidate))) return candidate;
      }
    } catch (IOException | SecurityException e) {
      LOG.debug("Cannot list claims in {}", directory, e);
    }
    return null;
  }

  @Override
  public synchronized void close() throws IOException {
    if (released) return;
    released = true;
    try {
      release();
    } finally {
      // The lock outlives the marker so that a taker never sees a free lock behind a live marker.
      closeQuietly(lock);
    }
    // Only once the shared name is provably free: while a release is unresolved the claim is the
    // evidence an operator needs to match the stuck marker to its owner.
    discard(mount, claim);
  }

  private void release() throws IOException {
    // Since reservations can be taken over, this one may have changed hands while this writer was
    // still running: the server expires the lease of a client it cannot reach, and a restart of
    // the query then finds the lock free. Never unlink a later owner's marker, and never report
    // such a write as coordinated.
    if (inode != null) {
      Long current = mount.inodeOf(marker);
      if (current != null && !inode.equals(current)) {
        throw new IOException("Checkpoint reservation " + marker + " was taken over by another writer "
            + "while this writer still held it (the filesystem released this writer's lock on " + claim
            + "). This writer must stop: a restart of the same query is publishing this checkpoint.");
      }
    }
    IOException failure;
    try {
      mount.delete(marker);
      return;
    } catch (IOException e) {
      failure = e;
    }
    // Never retry an ambiguous unlink: a later writer may already own this name. Decide on
    // evidence instead, which a plain empty marker could not provide.
    if (inode == null) {
      throw new IOException("Cannot confirm release of checkpoint reservation " + marker, failure);
    }
    Evidence held = confirm(mount, marker, inode);
    if (held == null) {
      LOG.warn("Checkpoint reservation {} was released although the unlink failed; the name is "
          + "free or already held by another writer.", marker, failure);
      return;
    }
    throw new IOException("Checkpoint reservation " + marker + " is still held by this writer's "
        + "claim " + claim + " after a failed release (" + held + ")", failure);
  }

  private enum Evidence { DIRECT, AFTER_REFRESH }

  /** Non-null only if the marker currently resolves to this writer's own claim inode. */
  private static Evidence confirm(Mount mount, Path marker, Long inode) {
    if (inode == null) return null;
    if (inode.equals(mount.inodeOf(marker))) return Evidence.DIRECT;
    // The client may still answer this name from a lookup cache that a failed LINK or UNLINK does
    // not refresh. Changing the directory makes it ask the server again.
    refresh(mount, marker.getParent());
    return inode.equals(mount.inodeOf(marker)) ? Evidence.AFTER_REFRESH : null;
  }

  /** A unique directory mutation; never reuse a probe across attempts or clients. */
  private static void refresh(Mount mount, Path directory) {
    if (directory == null) return;
    Path probe = directory.resolve(".refresh." + UUID.randomUUID() + ".tmp");
    try {
      mount.createFile(probe);
    } catch (IOException | SecurityException e) {
      LOG.debug("Could not probe {} to refresh its lookups", directory, e);
      return; // never unlink a name whose creation we could not confirm
    }
    try {
      mount.delete(probe);
    } catch (IOException | SecurityException e) {
      LOG.warn("Could not delete the lookup refresh probe {}; it is left behind", probe, e);
    }
  }

  private static void discard(Mount mount, Path claim) {
    try {
      mount.delete(claim);
    } catch (NoSuchFileException e) {
      // A lost unlink reply for our own private name is harmless: absence is the intended outcome.
      LOG.debug("Private checkpoint claim {} was already gone", claim, e);
    } catch (IOException | SecurityException e) {
      LOG.warn("Left the private checkpoint claim {} behind", claim, e);
    }
  }

  private static void closeQuietly(Closeable c) {
    if (c == null) return;
    try {
      c.close();
    } catch (IOException | RuntimeException e) {
      LOG.debug("Releasing a claim lock failed", e);
    }
  }

  private static String digestOf(String name) {
    try {
      byte[] hash = MessageDigest.getInstance("SHA-256").digest(name.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(hash);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is required by Java", e);
    }
  }
}
