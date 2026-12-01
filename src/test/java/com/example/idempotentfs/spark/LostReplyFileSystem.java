// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;

/**
 * Test file system "lostreply:///" backed by the local disk. When armed, a rename of a "*.tmp" file
 * (or its ".crc" side file) is really applied and then reported as failed: exactly what an NFS
 * client sees on a shared filesystem when the reply to a RENAME is lost and the retransmission gets ENOENT.
 *
 * <p>Two shapes, both possible in Hadoop 3.3.4: RawLocalFileSystem.rename() calls File.renameTo(),
 * which swallows ENOENT and returns false; Hadoop then falls back to FileUtil.copy(), whose
 * getFileStatus(src) throws FileNotFoundException (mode THROW). A FileSystem that just returns
 * false is covered by mode RETURN_FALSE. FAIL_NOT_APPLIED and FALSE_NOT_APPLIED throw or return
 * false, respectively, without moving anything: the manager must not hide these genuine failures.
 *
 * <p>The fault can be narrowed with {@link #onlyDestinations} (a regex searched in the destination
 * path, so a test can target one kind of checkpoint file) and made random with
 * {@link #probability}. The destinations that lost a reply are recorded in {@link #injectedFor}.
 * Delete replies can be lost too, see {@link #loseDeleteReplies}.
 */
public class LostReplyFileSystem extends RawLocalFileSystem {
  public enum Mode { THROW, RETURN_FALSE, FAIL_NOT_APPLIED, FALSE_NOT_APPLIED }

  public static volatile boolean armed = false;
  public static volatile Mode mode = Mode.THROW;
  /** Optional independent reply for a selected temp checksum rename (e.g. during repair). */
  static volatile Mode checksumMode;
  /** The exact exception to throw in FAIL_NOT_APPLIED mode, if supplied. */
  static volatile IOException unappliedException;
  public static volatile Pattern onlyDestinations = null;
  public static volatile double probability = 1.0;
  public static volatile boolean loseDeleteReplies = false;
  /** When true every rename is a candidate, not only those of "*.tmp" files (RDD/DStream checkpoints). */
  public static volatile boolean matchAnyRename = false;
  /** When true only the rename of the ".crc" side file loses its reply; the data rename works. */
  public static volatile boolean checksumOnly = false;
  /** When true each destination loses the reply of its first rename only (retries then succeed). */
  public static volatile boolean oncePerDestination = false;
  private static final java.util.Set<String> ALREADY_HIT = java.util.concurrent.ConcurrentHashMap.newKeySet();
  /** Runs after a rename was applied and before its reply is lost; lets a test race a second writer. */
  public static volatile Runnable afterAppliedRename = null;
  public static final AtomicInteger injected = new AtomicInteger();
  public static final AtomicInteger deleteRepliesLost = new AtomicInteger();
  public static final List<String> injectedFor = new CopyOnWriteArrayList<>();
  private static final Object RANDOM_LOCK = new Object();
  private static Random random = new Random(1);

  public static void reset(boolean arm) {
    reset(arm, Mode.THROW);
  }

  public static void reset(boolean arm, Mode m) {
    armed = arm;
    mode = m;
    checksumMode = null;
    unappliedException = null;
    onlyDestinations = null;
    probability = 1.0;
    loseDeleteReplies = false;
    matchAnyRename = false;
    checksumOnly = false;
    oncePerDestination = false;
    ALREADY_HIT.clear();
    afterAppliedRename = null;
    injected.set(0);
    deleteRepliesLost.set(0);
    injectedFor.clear();
    synchronized (RANDOM_LOCK) {
      random = new Random(1);
    }
  }

  /** Arms the fault for renames whose destination path contains a match of {@code regex}. */
  public static void armFor(String regex, Mode m) {
    reset(true, m);
    onlyDestinations = Pattern.compile(regex);
  }

  /** Arms lost replies for deletes only: every rename behaves normally. */
  public static void armDeletesOnly() {
    reset(true, Mode.THROW);
    onlyDestinations = Pattern.compile("^(?!)");
    loseDeleteReplies = true;
  }

  public static void setSeed(long seed) {
    synchronized (RANDOM_LOCK) {
      random = new Random(seed);
    }
  }

  @Override
  public URI getUri() {
    return URI.create("lostreply:///");
  }

  @Override
  public String getScheme() {
    return "lostreply";
  }

  /**
   * The destination as the tests name it: a checksum file ".N.crc" counts as the file "N" it
   * belongs to, so one regex selects a data file and its checksum alike.
   */
  static String logicalPath(Path dst) {
    String name = dst.getName();
    if (name.startsWith(".") && name.endsWith(".crc")) {
      name = name.substring(1, name.length() - ".crc".length());
    }
    Path parent = dst.getParent();
    return (parent == null ? "" : parent.toUri().getPath()) + "/" + name;
  }

  private static boolean selected(Path dst) {
    Pattern only = onlyDestinations;
    if (only != null && !only.matcher(logicalPath(dst)).find()) {
      return false;
    }
    if (probability < 1.0) {
      synchronized (RANDOM_LOCK) {
        if (random.nextDouble() >= probability) {
          return false;
        }
      }
    }
    return !oncePerDestination || ALREADY_HIT.add(logicalPath(dst));
  }

  @Override
  public boolean rename(Path src, Path dst) throws IOException {
    String name = src.getName();
    boolean checksum = name.endsWith(".tmp.crc");
    boolean candidate = armed
        && (checksumOnly ? checksum : matchAnyRename || name.endsWith(".tmp") || checksum)
        && selected(dst);
    Mode crcMode = checksumMode;
    Mode reply = checksum && crcMode != null ? crcMode : mode;
    if (candidate && (reply == Mode.FAIL_NOT_APPLIED || reply == Mode.FALSE_NOT_APPLIED)) {
      injected.incrementAndGet();
      injectedFor.add(logicalPath(dst));
      if (reply == Mode.FALSE_NOT_APPLIED) {
        return false;
      }
      IOException error = unappliedException;
      if (error != null) {
        throw error;
      }
      throw new IOException("simulated: rename of " + src + " failed and was not applied");
    }
    boolean applied = super.rename(src, dst);
    if (applied && candidate) {
      injected.incrementAndGet();
      injectedFor.add(logicalPath(dst));
      Runnable hook = afterAppliedRename;
      if (hook != null) {
        hook.run();
      }
      if (reply == Mode.RETURN_FALSE) {
        return false;
      }
      throw new FileNotFoundException("File " + src + " does not exist (simulated: rename applied, "
          + "reply lost, retransmission answered ENOENT)");
    }
    return applied;
  }

  /**
   * With {@link #loseDeleteReplies}: the delete is applied, then reported as ENOENT. For a file,
   * RawLocalFileSystem.delete() calls File.delete(), which turns ENOENT into "false" (it never
   * throws), so that is what is returned here.
   */
  @Override
  public boolean delete(Path p, boolean recursive) throws IOException {
    boolean deleted = super.delete(p, recursive);
    if (deleted && armed && loseDeleteReplies) {
      deleteRepliesLost.incrementAndGet();
      return false;
    }
    return deleted;
  }
}
