// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Cases the manager must get right besides the plain lost reply: it must not hide real failures,
 * must not claim another writer's file, and must leave every file readable.
 */
public class IdempotentRenameEdgeCaseTest {

  private File dir;
  private Configuration conf;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(new File("target").getAbsoluteFile().toPath(), "ckpt-edge").toFile();
    conf = new Configuration();
    conf.set("fs.lostreply.impl", LostReplyFileSystem.class.getName());
    conf.set("fs.lostreplycrc.impl", LostReplyChecksumFileSystem.class.getName());
    conf.setBoolean("fs.lostreplycrc.impl.disable.cache", true);
    LostReplyFileSystem.reset(false);
  }

  @After
  public void tearDown() {
    LostReplyFileSystem.reset(false);
  }

  private Path path(String scheme, String name) {
    return new Path(scheme + "://" + new File(dir, name).getAbsolutePath());
  }

  private static void write(CheckpointFileManager fm, Path p, boolean overwrite, byte[] data)
      throws IOException {
    CancellableFSDataOutputStream out = fm.createAtomic(p, overwrite);
    out.write(data);
    out.close();
  }

  private static byte[] read(CheckpointFileManager fm, Path p, int len) throws IOException {
    byte[] b = new byte[len];
    try (FSDataInputStream in = fm.open(p)) {
      in.readFully(b);
      assertEquals("file is longer than expected", -1, in.read());
    }
    return b;
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static List<String> tempFiles(File d) {
    List<String> out = new ArrayList<>();
    File[] kids = d.listFiles();
    if (kids != null) {
      for (File k : kids) {
        if (k.getName().contains(".tmp")) {
          out.add(k.getName());
        }
      }
    }
    return out;
  }

  /** A rename that genuinely failed (not applied) must still fail, and leave no file behind. */
  @Test
  public void renameThatWasNotAppliedStillFails() throws Exception {
    for (String scheme : new String[] {"lostreply", "lostreplycrc"}) {
      Path p = path(scheme, "not-applied-" + scheme);
      CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
      LostReplyFileSystem.reset(true, LostReplyFileSystem.Mode.FAIL_NOT_APPLIED);
      try {
        write(fm, p, false, bytes("data"));
        fail(scheme + ": a rename that was not applied was reported as successful");
      } catch (IOException expected) {
        // the original error
      }
      assertFalse(fm.exists(p));
    }
  }

  /**
   * On the checksum file system the data rename works and only the ".crc" rename loses its reply.
   * The data file is in place; the checksum must end up next to it so the file stays readable.
   */
  @Test
  public void onlyTheChecksumRenameLosesItsReply() throws Exception {
    Path p = path("lostreplycrc", "crc-only");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
    LostReplyFileSystem.reset(true);
    LostReplyFileSystem.checksumOnly = true;
    write(fm, p, false, bytes("checksummed content"));
    assertEquals(1, LostReplyFileSystem.injected.get());
    LostReplyFileSystem.reset(false);
    assertArrayEquals(bytes("checksummed content"), read(fm, p, 19));
    assertTrue("checksum file missing", new File(dir, ".crc-only.crc").exists());
    assertEquals(new ArrayList<String>(), tempFiles(dir));
  }

  /** Same, while overwriting a file that already has a different checksum. */
  @Test
  public void onlyTheChecksumRenameLosesItsReplyWhileOverwriting() throws Exception {
    Path p = path("lostreplycrc", "crc-only-overwrite");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
    write(fm, p, true, bytes("old old old old"));
    LostReplyFileSystem.reset(true);
    LostReplyFileSystem.checksumOnly = true;
    write(fm, p, true, bytes("new content, longer"));
    LostReplyFileSystem.reset(false);
    assertArrayEquals(bytes("new content, longer"), read(fm, p, 19));
  }

  /**
   * Our rename lands, its reply is lost, and before we look another writer replaces the file. The
   * destination then has a different inode: we must report the failure, not claim the file.
   */
  @Test
  public void anotherWriterReplacedTheFileBeforeWeLooked() throws Exception {
    Path p = path("lostreply", "raced");
    File target = new File(dir, "raced");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
    LostReplyFileSystem.reset(true);
    LostReplyFileSystem.afterAppliedRename = () -> {
      try {
        File other = new File(dir, "other-writer");
        Files.write(other.toPath(), bytes("the other writer"));
        Files.move(other.toPath(), target.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    };
    try {
      write(fm, p, true, bytes("our content"));
      fail("the manager claimed a file another writer put there");
    } catch (IOException expected) {
      // reported, as the stock manager would
    }
    assertArrayEquals(bytes("the other writer"), Files.readAllBytes(target.toPath()));
  }

  /** Two writers race for the same batch file without overwrite: exactly one wins, both see it. */
  @Test
  public void twoWritersOnlyOneWinsEvenWhenTheWinnerLosesItsReply() throws Exception {
    Path p = path("lostreply", "batch-7");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
    LostReplyFileSystem.reset(true);
    AtomicReference<Throwable> second = new AtomicReference<>();
    LostReplyFileSystem.afterAppliedRename = () -> {
      LostReplyFileSystem.afterAppliedRename = null;
      try {
        write(fm, p, false, bytes("second"));
      } catch (Throwable t) {
        second.set(t);
      }
    };
    write(fm, p, false, bytes("first!"));
    assertNotNull("the second writer must lose", second.get());
    // The first close is still in progress. This is not evidence of a committed batch file.
    assertTrue("unexpected: " + second.get(), second.get() instanceof IOException);
    assertFalse(second.get() instanceof org.apache.hadoop.fs.FileAlreadyExistsException);
    LostReplyFileSystem.reset(false);
    assertArrayEquals(bytes("first!"), read(fm, p, 6));
  }

  /** cancel() and delete() must not fail when the delete's reply is lost. */
  @Test
  public void lostDeleteRepliesAreHarmless() throws Exception {
    for (String scheme : new String[] {"lostreply", "lostreplycrc"}) {
      Path p = path(scheme, "deleted-" + scheme);
      CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
      write(fm, p, false, bytes("x"));
      LostReplyFileSystem.armDeletesOnly();
      fm.delete(p);
      assertFalse(fm.exists(p));
      CancellableFSDataOutputStream out = fm.createAtomic(path(scheme, "cancelled-" + scheme), false);
      out.write(bytes("y"));
      out.cancel();
      assertTrue(scheme + ": delete replies were not lost", LostReplyFileSystem.deleteRepliesLost.get() > 0);
      LostReplyFileSystem.reset(false);
      assertEquals(new ArrayList<String>(), tempFiles(dir));
    }
  }

  /**
   * Many threads write and overwrite files while a random half of the renames lose their reply. No
   * write may fail and every file must hold exactly the last content written to it.
   */
  @Test
  public void randomLostRepliesUnderConcurrency() throws Exception {
    for (String scheme : new String[] {"lostreply", "lostreplycrc"}) {
      File sub = new File(dir, "concurrent-" + scheme);
      assertTrue(sub.mkdirs());
      Path base = new Path(scheme + "://" + sub.getAbsolutePath());
      CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(base, conf);
      LostReplyFileSystem.reset(true);
      LostReplyFileSystem.probability = 0.5;
      LostReplyFileSystem.setSeed(42);
      int threads = 8;
      int filesPerThread = 5;
      int rounds = 10;
      List<Thread> workers = new ArrayList<>();
      List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());
      for (int t = 0; t < threads; t++) {
        final int id = t;
        Thread w = new Thread(() -> {
          try {
            for (int r = 0; r < rounds; r++) {
              for (int f = 0; f < filesPerThread; f++) {
                Path p = new Path(base, "t" + id + "-f" + f);
                write(fm, p, r > 0, content(id, f, r));
              }
            }
          } catch (Throwable e) {
            errors.add(e);
          }
        });
        w.start();
        workers.add(w);
      }
      for (Thread w : workers) {
        w.join();
      }
      int injected = LostReplyFileSystem.injected.get();
      LostReplyFileSystem.reset(false);
      assertEquals(scheme + ": writes failed: " + errors, 0, errors.size());
      assertTrue(scheme + ": too few lost replies to mean anything: " + injected, injected > 50);
      for (int t = 0; t < threads; t++) {
        for (int f = 0; f < filesPerThread; f++) {
          byte[] expected = content(t, f, rounds - 1);
          assertArrayEquals(scheme + " t" + t + "-f" + f, expected,
              read(fm, new Path(base, "t" + t + "-f" + f), expected.length));
        }
      }
      assertEquals(new ArrayList<String>(), tempFiles(sub));
    }
  }

  private static byte[] content(int thread, int file, int round) {
    // Different lengths per round, so a stale checksum or a half-replaced file is detected.
    StringBuilder sb = new StringBuilder("thread " + thread + " file " + file + " round " + round);
    for (int i = 0; i < round; i++) {
      sb.append('.');
    }
    return bytes(sb.toString());
  }

  /** Values written through DataOutputStream (like state-store files) survive a lost reply. */
  @Test
  public void binaryStateFileSurvivesLostReply() throws Exception {
    Path p = path("lostreplycrc", "1.delta");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(p, conf);
    LostReplyFileSystem.reset(true);
    CancellableFSDataOutputStream out = fm.createAtomic(p, true);
    for (int i = 0; i < 1000; i++) {
      out.writeInt(i);
    }
    out.writeInt(-1);
    out.close();
    LostReplyFileSystem.reset(false);
    try (DataInputStream in = fm.open(p)) {
      for (int i = 0; i < 1000; i++) {
        assertEquals(i, in.readInt());
      }
      assertEquals(-1, in.readInt());
    }
  }
}
