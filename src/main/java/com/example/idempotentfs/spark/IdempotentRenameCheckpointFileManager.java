package com.example.idempotentfs.spark;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFileSystem;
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
 * In every other case the original exception is rethrown unchanged. If the inode cannot be read
 * (non-local file system, no unix:ino support) the behaviour is identical to the default manager.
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
  }

  @Override
  public void renameTempFile(Path srcPath, Path dstPath, boolean overwriteIfPossible) {
    final Long srcInode = inodeOf(srcPath);
    final Path srcCrc = checksumFileOf(srcPath);
    final Long srcCrcInode = srcCrc == null ? null : inodeOf(srcCrc);
    try {
      super.renameTempFile(srcPath, dstPath, overwriteIfPossible);
    } catch (Throwable t) {
      String seen = confirmApplied(srcInode, srcPath, dstPath);
      if (seen != null) {
        completeChecksumRename(srcCrc, srcCrcInode, dstPath);
        RECOVERED.incrementAndGet();
        LOG.warn("Rename {} -> {} reported '{}' but the source is gone and the destination has the "
            + "source's inode ({}, seen {}); treating the rename as successful (lost-reply replay).",
            srcPath, dstPath, t.toString(), srcInode, seen, t);
        return;
      }
      sneakyThrow(t);
    }
  }

  /** The side file holding the checksum of {@code path}, or null if this file system has none. */
  private Path checksumFileOf(Path path) {
    FileSystem fileSystem = fs();
    return fileSystem instanceof ChecksumFileSystem
        ? ((ChecksumFileSystem) fileSystem).getChecksumFile(path) : null;
  }

  /**
   * ChecksumFileSystem.rename() renames the data file and then its checksum file. If the data
   * rename is the one that lost its reply, the second step never ran: finish it, so the destination
   * is not left with the checksum of a file it replaced (which would fail every later read).
   */
  private void completeChecksumRename(Path srcCrc, Long srcCrcInode, Path dstPath) {
    if (srcCrc == null) {
      return;
    }
    try {
      FileSystem raw = ((ChecksumFileSystem) fs()).getRawFileSystem();
      Path dstCrc = checksumFileOf(dstPath);
      if (raw.exists(srcCrc)) {
        raw.rename(srcCrc, dstCrc);
      } else if (raw.exists(dstCrc) && (srcCrcInode == null || !srcCrcInode.equals(inodeOf(dstCrc)))) {
        // The temp file had no checksum, or its checksum is not the one at the destination.
        raw.delete(dstCrc, false);
      }
    } catch (IOException | RuntimeException e) {
      LOG.warn("Could not move the checksum file {} next to {}", srcCrc, dstPath, e);
    }
  }

  /**
   * Non-null only if the source no longer exists and the destination is the very file we renamed.
   * The value says how the destination was seen: "directly" or "after a directory refresh".
   */
  private String confirmApplied(Long srcInode, Path srcPath, Path dstPath) {
    if (srcInode == null) {
      return null;
    }
    try {
      if (fs().exists(srcPath)) {
        return null;
      }
      if (srcInode.equals(inodeOf(dstPath))) {
        return "directly";
      }
      // Spark checked that the destination did not exist just before the rename. The NFS client may
      // keep answering "not found" from its lookup cache, because a failed rename does not refresh
      // it. Changing the directory makes the client look the name up on the server again.
      refreshDirectory(dstPath.getParent(), dstPath.getName());
      if (srcInode.equals(inodeOf(dstPath))) {
        RECOVERED_AFTER_REFRESH.incrementAndGet();
        return "after a directory refresh";
      }
      return null;
    } catch (IOException | RuntimeException e) {
      // Not applied as far as we can tell; the original rename error is rethrown by the caller.
      LOG.warn("Could not confirm whether rename {} -> {} was applied; rethrowing the rename error",
          srcPath, dstPath, e);
      return null;
    }
  }

  /** Creates and deletes a temp file in {@code dir}, named like Spark's own temp files. */
  void refreshDirectory(Path dir, String name) { // package-private for tests
    java.nio.file.Path probe =
        Paths.get(dir.toUri().getPath(), "." + name + "." + UUID.randomUUID() + ".tmp");
    try {
      Files.createFile(probe);
    } catch (IOException | RuntimeException e) {
      LOG.warn("Could not create probe file {} in {}; the directory may not be visible to the client",
          probe, dir, e);
    }
    try {
      Files.deleteIfExists(probe);
    } catch (IOException | RuntimeException e) {
      LOG.warn("Could not delete probe file {}; it is left behind in {}", probe, dir, e);
    }
  }

  /** The inode of a path on a locally mounted file system (a shared mount, e.g. NFS), else null. */
  Long inodeOf(Path path) { // package-private for tests
    // Unwrap wrappers (checksum LocalFileSystem, Hive's ProxyLocalFileSystem, other filters) down to
    // the file system that really does the I/O; only a local one has inodes we can read.
    FileSystem fileSystem = fs();
    for (int depth = 0; depth < 8 && fileSystem instanceof FilterFileSystem; depth++) {
      fileSystem = ((FilterFileSystem) fileSystem).getRawFileSystem();
    }
    if (!(fileSystem instanceof RawLocalFileSystem)) {
      return null;
    }
    try {
      Object ino = Files.getAttribute(Paths.get(path.toUri().getPath()), "unix:ino");
      return ino == null ? null : ((Number) ino).longValue();
    } catch (NoSuchFileException e) {
      // A missing file says nothing about whether inode numbers can be read, so it is not reported.
      LOG.debug("No file to read the inode of: {}", path);
      return null;
    } catch (IOException | RuntimeException e) {
      // RuntimeException also covers UnsupportedOperationException (no unix:ino on this platform).
      // Falling back to default behaviour is valid, but it silently disables the fix, so say so
      // once per JVM with the cause and at DEBUG afterwards.
      if (INODE_FALLBACK_WARNED.compareAndSet(false, true)) {
        LOG.warn("Cannot read inode of {}; lost-reply recovery is disabled and renames behave like the "
            + "default checkpoint manager", path, e);
      } else {
        LOG.debug("Cannot read inode of {}: {}", path, e.toString());
      }
      return null;
    }
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(Throwable t) throws T {
    // Spark's Scala signatures declare no checked exceptions but rely on IOException subtypes
    // (e.g. FileAlreadyExistsException) propagating unchanged, so rethrow as-is.
    throw (T) t;
  }
}
