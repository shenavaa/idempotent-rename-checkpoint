// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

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
 * holding this writer's own inode, the operation fails rather than guess. There is no timeout and
 * no lease stealing; a paused writer legitimately keeps its reservation.
 */
final class CheckpointRenameGuard implements Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(CheckpointRenameGuard.class);
  private static final Mount LOCAL = new Mount();

  private final Mount mount;
  private final Path marker;
  private final Path claim;
  private final Long inode;
  private boolean released;

  private CheckpointRenameGuard(Mount mount, Path marker, Path claim, Long inode) {
    this.mount = mount;
    this.marker = marker;
    this.claim = claim;
    this.inode = inode;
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
    return acquire(destination, LOCAL);
  }

  static CheckpointRenameGuard acquire(Path destination, Mount mount) throws IOException {
    // Bound the marker length even for a NAME_MAX-length destination. The parent scopes the hash.
    String prefix = ".checkpoint-rename-" + digestOf(destination.getFileName().toString());
    Path marker = destination.resolveSibling(prefix + ".lock");
    Path claim = destination.resolveSibling(prefix + "." + UUID.randomUUID() + ".claim");
    createClaim(mount, claim);
    Long inode = mount.inodeOf(claim);
    try {
      reserve(mount, destination, marker, claim, inode);
    } catch (IOException | RuntimeException e) {
      discard(mount, claim); // a failed acquire must not leave a private claim behind
      throw e;
    }
    return new CheckpointRenameGuard(mount, marker, claim, inode);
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

  private static void reserve(Mount mount, Path destination, Path marker, Path claim, Long inode)
      throws IOException {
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
    if (failure instanceof FileAlreadyExistsException) {
      // Another writer's inode, so not evidence of an already-committed Spark batch either. No
      // timeout or lease stealing: a paused writer can still legitimately own this marker.
      throw new IOException("Checkpoint rename already reserved for " + destination + " at "
          + marker + " (held by another writer's claim)", failure);
    }
    throw new IOException("Cannot establish checkpoint reservation " + marker, failure);
  }

  @Override
  public synchronized void close() throws IOException {
    if (released) return;
    released = true;
    release();
    // Only once the shared name is provably free: while a release is unresolved the claim is the
    // evidence an operator needs to match the stuck marker to its owner.
    discard(mount, claim);
  }

  private void release() throws IOException {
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

  private static String digestOf(String name) {
    try {
      byte[] hash = MessageDigest.getInstance("SHA-256").digest(name.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(hash);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is required by Java", e);
    }
  }
}
