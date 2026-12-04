// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFileSystem;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Structured Streaming {@code CheckpointFileManager} that tolerates a RENAME whose reply was lost.
 *
 * <p>Background: some NFS servers keep no persistent reply cache. If the reply to a
 * successful NFS RENAME is lost (reconnect, load-shedding quiesce, NFS4ERR_DELAY), the client
 * retransmits, the server no longer has the source, and the call fails with ENOENT although the
 * rename took effect. Spark writes every checkpoint file as "write temp file, then rename", so such
 * a failure fails the micro-batch.
 *
 * <p>Approach: before renaming, remember the inode of the (UUID-named, writer-private) temp file.
 * If the rename then fails, the source is gone, and the destination carries the same inode, then our
 * own rename already took effect and only the reply was lost, so the call is reported as successful.
 * A checksummed write also needs its matching checksum. An unconfirmed I/O failure fails the write;
 * an existing destination by itself is never evidence of a successful overwrite. This is a
 * FileSystem-based manager for a locally mounted POSIX filesystem, not Spark's FileContext default.
 *
 * <p>Each destination is reserved through {@link CheckpointRenameGuard} while it is published, and
 * a reservation left by a dead writer of the same streaming query is taken over. A filesystem that
 * returns false rather than replace an existing file (Hive's ProxyLocalFileSystem, which Spark
 * distributions with Hive register for file://) is bypassed for that one rename, on the layer
 * below it, when both inodes are provably unchanged.
 *
 * <p>Enable with:
 * <pre>
 *   spark.sql.streaming.checkpointFileManagerClass=com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager
 * </pre>
 */
public class IdempotentRenameCheckpointFileManager extends FileSystemBasedCheckpointFileManager {

  private static final Logger LOG =
      LoggerFactory.getLogger(IdempotentRenameCheckpointFileManager.class);

  private static final AtomicLong RECOVERED = new AtomicLong();
  private static final AtomicLong RECOVERED_AFTER_REFRESH = new AtomicLong();
  private static final AtomicBoolean INODE_FALLBACK_WARNED = new AtomicBoolean();
  private static final AtomicBoolean REPLACE_BELOW_LOGGED = new AtomicBoolean();

  private final RawLocalFileSystem local;
  private final ChecksumFileSystem checksums;
  private final Configuration conf;

  private enum Evidence { DIRECT, AFTER_REFRESH }
  private record Recovery(IOException failure, long inode, Evidence evidence) { }

  /**
   * Explicit identity for the dead-owner takeover, for writers outside a Spark task or driver
   * (set both, or neither). Inside Spark the manager reads the query id and run id itself.
   */
  public static final String QUERY_ID_KEY = "idempotentfs.checkpoint.queryId";
  public static final String RUN_ID_KEY = "idempotentfs.checkpoint.runId";

  private static final String HOST = hostName();

  /** How many of the recovered renames were only visible after refreshing the directory. */
  public static long recoveredAfterRefreshCount() {
    return RECOVERED_AFTER_REFRESH.get();
  }

  /** Number of renames, in this JVM, that failed but were found applied and reported as successful. */
  public static long recoveredRenameCount() {
    return RECOVERED.get();
  }

  /** Required by CheckpointFileManager.create(): looked up reflectively as (Path, Configuration). */
  public IdempotentRenameCheckpointFileManager(Path path, Configuration hadoopConf) {
    super(path, hadoopConf);
    FileSystem underlying = fs();
    ChecksumFileSystem found = null;
    for (int depth = 0; depth < 8 && underlying instanceof FilterFileSystem; depth++) {
      FileSystem next = ((FilterFileSystem) underlying).getRawFileSystem();
      if (next == underlying) break;
      if (found == null && underlying instanceof ChecksumFileSystem) {
        found = (ChecksumFileSystem) underlying;
      }
      underlying = next;
    }
    local = underlying instanceof RawLocalFileSystem ? (RawLocalFileSystem) underlying : null;
    if (local == null) {
      throw new IllegalArgumentException("Checkpoint recovery requires a locally mounted POSIX filesystem; got "
          + fs().getClass().getName() + " for " + path);
    }
    checksums = found;
    conf = hadoopConf;
  }

  /**
   * The Spark query this writer belongs to, or anonymous. Spark publishes the persistent query id
   * as the local property {@code sql.streaming.queryId} and the per-start run id as the job group,
   * both on the driver thread that runs the micro-batch and, copied, on every task of that batch.
   */
  CheckpointRenameGuard.Owner owner() {
    String queryId = conf.get(QUERY_ID_KEY);
    String runId = conf.get(RUN_ID_KEY);
    if (queryId == null) {
      try {
        org.apache.spark.TaskContext task = org.apache.spark.TaskContext.get();
        if (task != null) {
          queryId = task.getLocalProperty("sql.streaming.queryId");
          runId = task.getLocalProperty("spark.jobGroup.id");
        } else {
          scala.Option<org.apache.spark.sql.SparkSession> active =
              org.apache.spark.sql.SparkSession.getActiveSession();
          if (active.isDefined()) {
            org.apache.spark.SparkContext sc = active.get().sparkContext();
            queryId = sc.getLocalProperty("sql.streaming.queryId");
            runId = sc.getLocalProperty("spark.jobGroup.id");
          }
        }
      } catch (RuntimeException | LinkageError e) {
        LOG.debug("No Spark identity available for the checkpoint reservation", e);
      }
    }
    if (queryId == null || queryId.isEmpty()) return CheckpointRenameGuard.Owner.ANONYMOUS;
    return new CheckpointRenameGuard.Owner(queryId, runId, HOST, ProcessHandle.current().pid());
  }

  private static String hostName() {
    try {
      return java.net.InetAddress.getLocalHost().getHostName();
    } catch (IOException | RuntimeException e) {
      return null;
    }
  }

  @Override
  public void renameTempFile(Path srcPath, Path dstPath, boolean overwriteIfPossible) {
    Recovery recovered;
    try (CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(local.pathToFile(dstPath).toPath(), owner())) {
      recovered = publish(srcPath, dstPath, overwriteIfPossible);
    } catch (IOException failure) {
      // Spark's close() *swallows* Hadoop FileAlreadyExistsException in overwrite mode. A failure
      // that was not confirmed must escape it, retaining the original cause for diagnosis.
      sneakyThrow(overwriteIfPossible && failure instanceof FileAlreadyExistsException
          ? new IOException("Could not confirm replacement of " + dstPath, failure) : failure);
      return;
    }
    if (recovered == null) return;
    RECOVERED.incrementAndGet();
    if (recovered.evidence() == Evidence.AFTER_REFRESH) RECOVERED_AFTER_REFRESH.incrementAndGet();
    LOG.warn("Rename {} -> {} confirmed after an I/O failure (inode {}, {}); treating the write "
        + "as successful.", srcPath, dstPath, recovered.inode(), recovered.evidence(), recovered.failure());
  }

  private Recovery publish(Path src, Path dst, boolean overwrite) throws IOException {
    // Never allow Hadoop to interpret a directory destination as "move the temp file inside it".
    FileStatus existing = statusIfPresent(fs(), dst);
    if (existing != null) {
      if (!overwrite) throw new FileAlreadyExistsException("Checkpoint already exists: " + dst);
      if (existing.isDirectory()) throw new IOException("Checkpoint destination is a directory: " + dst);
    }
    Long inode = inodeOf(src);
    Long previous = existing != null && existing.isFile() ? inodeOf(dst) : null;
    ChecksumSnapshot crc = checksums == null || inode == null ? null : snapshotChecksum(src);
    IOException failure;
    boolean declined = false;
    try {
      // Inspect the actual return, not super.renameTempFile(): the latter treats false as success
      // when overwrite is enabled and the *old* file still exists.
      if (fs().rename(src, dst)) return null;
      failure = new IOException("rename returned false: " + src + " -> " + dst);
      declined = true;
    } catch (IOException e) {
      if (isInterruption(e)) throw e;
      failure = e;
    }
    // Hadoop's FileSystem.rename may decline to replace an existing file, and the class that Spark
    // distributions with Hive resolve file:// to (ProxyLocalFileSystem) always does. A retried
    // state store commit overwrites the file its earlier attempt published, so declining must not
    // fail the task forever. When both names are provably untouched, replace the file with the
    // mount's own atomic rename, one layer down, and move the checksum here.
    boolean replaced = false;
    FileSystem below = declined ? layerBelow() : null;
    if (below != null && inode != null && previous != null
        && inode.equals(inodeOf(src)) && previous.equals(inodeOf(dst))) {
      if (REPLACE_BELOW_LOGGED.compareAndSet(false, true)) {
        LOG.info("{} declines to replace an existing checkpoint file; replacing through {} instead "
            + "(logged once).", fs().getClass().getName(), below.getClass().getName());
      }
      try {
        replaced = below.rename(src, dst);
      } catch (IOException e) {
        if (isInterruption(e)) throw e;
        e.addSuppressed(failure);
        failure = e;
      }
    }
    Evidence seen = confirmApplied(inode, fs(), src, dst);
    if (seen == null) throw failure;
    if (crc != null) {
      try {
        if (completeChecksumRename(crc, dst) == Evidence.AFTER_REFRESH) seen = Evidence.AFTER_REFRESH;
      } catch (IOException repair) {
        // A CRC conflict is not a data-file collision. Do not let Spark consume it as one.
        IOException incomplete = new IOException("Data reached " + dst
            + " but its checksum was not confirmed", repair);
        incomplete.addSuppressed(failure);
        throw incomplete;
      }
    }
    return replaced ? null : new Recovery(failure, inode, seen);
  }

  /** The filesystem under the outermost wrapper, or null when there is none. */
  private FileSystem layerBelow() {
    FileSystem below = checksums != null ? checksums.getRawFileSystem() : local;
    return below == fs() ? null : below;
  }

  private static boolean isInterruption(IOException e) {
    return e instanceof InterruptedIOException || e instanceof ClosedByInterruptException
        || Thread.currentThread().isInterrupted();
  }

  private static FileStatus statusIfPresent(FileSystem fileSystem, Path path) throws IOException {
    try {
      return fileSystem.getFileStatus(path);
    } catch (FileNotFoundException e) {
      return null;
    }
  }

  /** No inode is not the same as "there was no checksum": the fallback must not delete a live CRC. */
  private record ChecksumSnapshot(Path source, Long inode, boolean absent) { }

  private ChecksumSnapshot snapshotChecksum(Path src) throws IOException {
    Path path = checksums.getChecksumFile(src);
    Long inode = inodeOf(path);
    return new ChecksumSnapshot(path, inode, inode == null && !checksums.getRawFileSystem().exists(path));
  }

  /** Hadoop moves data and checksum separately. On the error path, prove the second move too. */
  private Evidence completeChecksumRename(ChecksumSnapshot crc, Path dataDst) throws IOException {
    Path src = crc.source();
    Path dst = checksums.getChecksumFile(dataDst);
    FileSystem raw = checksums.getRawFileSystem();
    if (crc.absent()) {
      if (raw.exists(src)) throw new IOException("Unexpected checksum at " + src);
      removeStaleChecksum(raw, dst);
      return Evidence.DIRECT;
    }
    if (crc.inode() == null) throw new IOException("Cannot verify the original checksum inode: " + src);
    Evidence seen = confirmApplied(crc.inode(), raw, src, dst);
    if (seen != null) return seen; // the checksum move itself may have lost its reply
    if (!crc.inode().equals(inodeOf(src))) throw new IOException("Original checksum missing or replaced: " + src);
    FileStatus existing = statusIfPresent(raw, dst);
    if (existing != null && !existing.isFile()) throw new IOException("Not a regular checksum file: " + dst);

    IOException failure = null;
    try {
      if (!raw.rename(src, dst)) {
        failure = new IOException("Checksum rename returned false: " + src + " -> " + dst);
      }
    } catch (IOException e) {
      if (isInterruption(e)) throw e;
      failure = e;
    }
    seen = confirmApplied(crc.inode(), raw, src, dst);
    if (seen == null) {
      if (failure != null) throw failure;
      throw new IOException("Checksum move did not put the expected inode at " + dst);
    }
    if (failure != null) LOG.warn("Checksum rename {} -> {} failed but was confirmed", src, dst, failure);
    return seen;
  }

  private static void removeStaleChecksum(FileSystem raw, Path dst) throws IOException {
    FileStatus existing = statusIfPresent(raw, dst);
    if (existing == null) return;
    if (!existing.isFile()) throw new IOException("Refusing to remove non-file checksum: " + dst);
    IOException failure = null;
    try {
      if (!raw.delete(dst, false)) failure = new IOException("Checksum delete returned false: " + dst);
    } catch (IOException e) {
      if (isInterruption(e)) throw e;
      failure = e;
    }
    if (raw.exists(dst)) {
      if (failure != null) throw failure;
      throw new IOException("Stale checksum still present: " + dst);
    }
    if (failure != null) LOG.warn("Checksum delete failed but absence was confirmed: {}", dst, failure);
  }

  /**
   * Non-null only if the source no longer exists and the destination is the very file we renamed.
   * Refresh once to overcome a negative lookup cached before the rename; do not retry the data move.
   */
  private Evidence confirmApplied(Long srcInode, FileSystem fileSystem, Path srcPath, Path dstPath) {
    if (srcInode == null) {
      return null;
    }
    try {
      if (fileSystem.exists(srcPath)) {
        return null;
      }
      if (srcInode.equals(inodeOf(dstPath))) {
        return Evidence.DIRECT;
      }
      // The destination was looked up just before the rename. The NFS client may
      // keep answering "not found" from its lookup cache, because a failed rename does not refresh
      // it. Changing the directory makes the client look the name up on the server again.
      refreshDirectory(dstPath.getParent(), dstPath.getName());
      if (!fileSystem.exists(srcPath) && srcInode.equals(inodeOf(dstPath))) {
        return Evidence.AFTER_REFRESH;
      }
      return null;
    } catch (IOException e) {
      // Not applied as far as we can tell; the original rename error is rethrown by the caller.
      LOG.warn("Could not confirm whether rename {} -> {} was applied; rethrowing the rename error",
          srcPath, dstPath, e);
      return null;
    }
  }

  /** A unique directory mutation; never reuse a probe across attempts or clients. */
  void refreshDirectory(Path dir, String name) { // package-private for tests
    java.nio.file.Path parent = local.pathToFile(dir == null ? new Path(".") : dir).toPath();
    java.nio.file.Path probe = parent.resolve(".refresh." + UUID.randomUUID() + ".tmp");
    try {
      Files.createFile(probe);
    } catch (IOException | SecurityException e) {
      LOG.warn("Could not create probe file {} in {}; the directory may not be visible to the client",
          probe, dir, e);
      return; // Never unlink a name whose creation we could not confirm.
    }
    try {
      Files.deleteIfExists(probe);
    } catch (IOException | SecurityException e) {
      LOG.warn("Could not delete probe file {}; it is left behind in {}", probe, dir, e);
    }
  }

  /** The inode of a path on a locally mounted file system (a shared mount, e.g. NFS), else null. */
  Long inodeOf(Path path) { // package-private for tests
    try {
      Object ino = Files.getAttribute(local.pathToFile(path).toPath(), "unix:ino", LinkOption.NOFOLLOW_LINKS);
      return ino == null ? null : ((Number) ino).longValue();
    } catch (NoSuchFileException e) {
      // A missing file says nothing about whether inode numbers can be read, so it is not reported.
      LOG.debug("No file to read the inode of: {}", path);
      return null;
    } catch (IOException | UnsupportedOperationException | SecurityException e) {
      // Without an identity a failed write cannot be confirmed. Warn once per JVM, then DEBUG.
      if (INODE_FALLBACK_WARNED.compareAndSet(false, true)) {
        LOG.warn("Cannot read inode of {}; a failed rename without inode evidence cannot be recovered", path, e);
      } else {
        LOG.debug("Cannot read inode of {}: {}", path, e.toString());
      }
      return null;
    }
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(IOException t) throws T {
    // Spark's Scala signatures declare no checked exceptions but rely on IOException subtypes
    // (e.g. FileAlreadyExistsException) propagating unchanged, so rethrow as-is.
    throw (T) t;
  }
}
