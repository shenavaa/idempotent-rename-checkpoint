// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.HarFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class IdempotentRenameCheckpointFileManagerTest {

  private File dir;
  private Configuration conf;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(new File("target").toPath().toAbsolutePath().getParent().resolve("target"),
        "ckpt-unit").toFile();
    conf = new Configuration();
    conf.set("fs.lostreply.impl", LostReplyFileSystem.class.getName());
    LostReplyFileSystem.reset(false);
  }

  @After
  public void tearDown() {
    LostReplyFileSystem.reset(false);
  }

  private Path target(String name) {
    return new Path("lostreply://" + new File(dir, name).getAbsolutePath());
  }

  private static void writeAtomic(CheckpointFileManager fm, Path path, boolean overwrite)
      throws IOException {
    org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream out =
        fm.createAtomic(path, overwrite);
    out.write("batch-0".getBytes(StandardCharsets.UTF_8));
    out.close();
  }

  @Test
  public void baselineFailsWhenRenameReplyIsLost() throws Exception {
    Path path = target("offsets-0");
    CheckpointFileManager stock = new FileSystemBasedCheckpointFileManager(path, conf);
    LostReplyFileSystem.reset(true);
    assertThrows(FileNotFoundException.class, () -> writeAtomic(stock, path, false));
    assertEquals(1, LostReplyFileSystem.injected.get());
  }

  @Test
  public void lostReplyRenameIsTreatedAsSuccess() throws Exception {
    Path path = target("offsets-1");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf);
    LostReplyFileSystem.reset(true);
    writeAtomic(fm, path, false);
    assertEquals(1, LostReplyFileSystem.injected.get());
    File written = new File(dir, "offsets-1");
    assertTrue(written.exists());
    assertEquals("batch-0", new String(Files.readAllBytes(written.toPath()), StandardCharsets.UTF_8));
    // The temp file must not be left behind.
    String[] leftovers = dir.list((d, n) -> n.endsWith(".tmp"));
    assertEquals(0, leftovers.length);
  }

  @Test
  public void normalRenameStillWorks() throws Exception {
    Path path = target("offsets-2");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf);
    writeAtomic(fm, path, false);
    assertEquals(0, LostReplyFileSystem.injected.get());
    assertTrue(new File(dir, "offsets-2").exists());
  }

  @Test
  public void remoteFilesystemCannotAccidentallyUseTheLocalRecoveryProtocol() {
    conf.set("fs.nonlocal.impl", NonLocalFileSystem.class.getName());
    Path archive = new Path("nonlocal:///checkpoint");
    IllegalArgumentException rejected = assertThrows(IllegalArgumentException.class,
        () -> new IdempotentRenameCheckpointFileManager(archive, conf));
    assertTrue(rejected.getMessage(), rejected.getMessage().contains("locally mounted POSIX"));
  }

  /** A non-local backend identifiable without mounting anything or opening a network connection. */
  public static class NonLocalFileSystem extends FilterFileSystem {
    public NonLocalFileSystem() { super(new HarFileSystem()); }
    @Override public URI getUri() { return URI.create("nonlocal:///"); }
    @Override public void initialize(URI name, Configuration config) { setConf(config); }
  }

  @Test
  public void existingDestinationStillRejectedWhenNotOverwriting() throws Exception {
    Path path = target("offsets-3");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf);
    writeAtomic(fm, path, false);
    // A second, genuinely different writer must still lose: different inode, rename must fail.
    Throwable t = assertThrowsAny(() -> writeAtomic(fm, path, false));
    assertTrue("unexpected: " + t, t instanceof java.nio.file.FileAlreadyExistsException
        || t instanceof org.apache.hadoop.fs.FileAlreadyExistsException
        || t instanceof org.apache.spark.SparkFileAlreadyExistsException
        || t.getClass().getName().contains("AlreadyExists"));
  }

  @Test
  public void genuinelyMissingSourceStillFails() throws Exception {
    Path path = target("offsets-4");
    IdempotentRenameCheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf);
    Path missingSrc = target(".nothing.tmp");
    Path dst = target("offsets-4");
    assertFalse(new File(dir, "offsets-4").exists());
    assertThrowsAny(() -> fm.renameTempFile(missingSrc, dst, false));
  }

  @Test
  public void differentFileAtDestinationIsNotMistakenForOurRename() throws Exception {
    Path dst = target("offsets-5");
    Files.write(new File(dir, "offsets-5").toPath(), "someone else".getBytes(StandardCharsets.UTF_8));
    IdempotentRenameCheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(dst, conf);
    // Source never existed and the destination is a different file: must not be reported as success.
    assertThrowsAny(() -> fm.renameTempFile(target(".ghost.tmp"), dst, true));
  }

  @Test
  public void lostReplyReportedAsFalseIsTreatedAsSuccess() throws Exception {
    Path path = target("offsets-6");
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf);
    LostReplyFileSystem.reset(true, LostReplyFileSystem.Mode.RETURN_FALSE);
    writeAtomic(fm, path, false);
    assertEquals(1, LostReplyFileSystem.injected.get());
    assertTrue(new File(dir, "offsets-6").exists());
  }

  @Test
  public void baselineFailsWhenLostReplyReportedAsFalse() throws Exception {
    Path path = target("offsets-7");
    CheckpointFileManager stock = new FileSystemBasedCheckpointFileManager(path, conf);
    LostReplyFileSystem.reset(true, LostReplyFileSystem.Mode.RETURN_FALSE);
    // Spark sees rename()==false with the destination present and raises "destination exists".
    Throwable t = assertThrowsAny(() -> writeAtomic(stock, path, false));
    assertTrue("unexpected: " + t, t.getClass().getName().contains("AlreadyExists"));
  }

  @Test
  public void checksumLocalFileSystemDataAndCrcRenamesBothLoseReplies() throws Exception {
    Configuration crcConf = new Configuration();
    crcConf.set("fs.lostreplycrc.impl", LostReplyChecksumFileSystem.class.getName());
    crcConf.setBoolean("fs.lostreplycrc.impl.disable.cache", true);
    Path path = new Path("lostreplycrc://" + new File(dir, "offsets-8").getAbsolutePath());

    CheckpointFileManager stock = new FileSystemBasedCheckpointFileManager(path, crcConf);
    LostReplyFileSystem.reset(true);
    assertThrowsAny(() -> writeAtomic(stock, path, false));

    Path path2 = new Path("lostreplycrc://" + new File(dir, "offsets-9").getAbsolutePath());
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path2, crcConf);
    LostReplyFileSystem.reset(true);
    writeAtomic(fm, path2, false);
    assertTrue(new File(dir, "offsets-9").exists());
    assertEquals("batch-0",
        new String(Files.readAllBytes(new File(dir, "offsets-9").toPath()), StandardCharsets.UTF_8));
  }

  @Test
  public void inodeIsReadableForPlainLocalCheckpointPath() throws Exception {
    // A plain local path is what a shared mount looks like to Spark. Even when the classpath
    // supplies a LocalFileSystem wrapper, the manager should find the local inode.
    File f = new File(dir, "plain");
    Files.write(f.toPath(), new byte[] {1});
    Path p = new Path(f.getAbsolutePath());
    Configuration plain = new Configuration();
    IdempotentRenameCheckpointFileManager fm =
        new IdempotentRenameCheckpointFileManager(p.getParent(), plain);
    String fsClass = p.getFileSystem(plain).getClass().getName();
    System.out.println("PLAIN_LOCAL_PATH_FILESYSTEM=" + fsClass);
    org.junit.Assert.assertNotNull("inode not readable; file system is " + fsClass, fm.inodeOf(p));
  }

  @Test
  public void lostReplyThroughFilterFileSystemIsTreatedAsSuccess() throws Exception {
    Configuration proxyConf = new Configuration();
    proxyConf.set("fs.lostreplyproxy.impl", LostReplyProxyFileSystem.class.getName());
    proxyConf.setBoolean("fs.lostreplyproxy.impl.disable.cache", true);
    Path path = new Path("lostreplyproxy://" + new File(dir, "offsets-10").getAbsolutePath());
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, proxyConf);
    LostReplyFileSystem.reset(true);
    writeAtomic(fm, path, false);
    assertEquals(1, LostReplyFileSystem.injected.get());
    assertTrue(new File(dir, "offsets-10").exists());
  }

  @Test
  public void overwriteOnDefaultLocalPathCannotSucceedWithOldContents() throws Exception {
    // A local wrapper may decline replacement. That is an observable failure, not a successful
    // commit of the old data as the new version.
    Configuration plain = new Configuration();
    Path root = new Path(dir.getAbsolutePath());
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(root, plain);
    Path path = new Path(root, "replacement");
    writeBytes(fm, path, new byte[] {5});
    int expected = 6;
    try {
      writeBytes(fm, path, new byte[] {6});
    } catch (IOException refused) {
      expected = 5;
    }
    try (java.io.DataInputStream in = fm.open(path)) {
      assertEquals(expected, in.readUnsignedByte());
      assertEquals(-1, in.read());
    }
  }

  @Test
  public void overwriteWithChecksumsStaysReadableAfterLostReply() throws Exception {
    // Overwrite an existing file on a checksum file system while the data rename loses its reply.
    // The destination must end up with the new file's checksum, not the replaced file's.
    Configuration crcConf = new Configuration();
    crcConf.set("fs.lostreplycrc.impl", LostReplyChecksumFileSystem.class.getName());
    crcConf.setBoolean("fs.lostreplycrc.impl.disable.cache", true);
    Path path = new Path("lostreplycrc://" + new File(dir, "state-1").getAbsolutePath());
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, crcConf);
    byte[] first = "first version of the file".getBytes(StandardCharsets.UTF_8);
    byte[] second = "second, different content".getBytes(StandardCharsets.UTF_8);
    writeBytes(fm, path, first);
    LostReplyFileSystem.reset(true);
    writeBytes(fm, path, second);
    assertTrue("injected=" + LostReplyFileSystem.injected.get(), LostReplyFileSystem.injected.get() >= 1);
    LostReplyFileSystem.reset(false);
    byte[] read = new byte[second.length];
    try (java.io.DataInputStream in = fm.open(path)) {
      in.readFully(read);
    }
    assertEquals(new String(second, StandardCharsets.UTF_8), new String(read, StandardCharsets.UTF_8));
  }

  @Test
  public void destinationHiddenByLookupCacheIsFoundAfterDirectoryRefresh() throws Exception {
    // Imitates an NFS client's lookup cache: after the failed rename the destination stays
    // "not found" until the directory has been changed.
    Path path = target("offsets-11");
    java.util.concurrent.atomic.AtomicBoolean refreshed = new java.util.concurrent.atomic.AtomicBoolean();
    CheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf) {
      @Override
      Long inodeOf(Path p) {
        return p.getName().equals("offsets-11") && !refreshed.get() ? null : super.inodeOf(p);
      }

      @Override
      void refreshDirectory(Path parent, String name) {
        super.refreshDirectory(parent, name);
        refreshed.set(true);
      }
    };
    long before = IdempotentRenameCheckpointFileManager.recoveredAfterRefreshCount();
    LostReplyFileSystem.reset(true);
    writeAtomic(fm, path, false);
    assertTrue(refreshed.get());
    assertEquals(1, IdempotentRenameCheckpointFileManager.recoveredAfterRefreshCount() - before);
    assertTrue(new File(dir, "offsets-11").exists());
    assertEquals("probe or temp file left behind", 0, dir.list((d, n) -> n.endsWith(".tmp")).length);
  }

  @Test
  public void directoryRefreshDoesNotTurnARealFailureIntoSuccess() throws Exception {
    // The source never existed and nothing is at the destination: still a failure after the refresh.
    Path dst = target("offsets-12");
    IdempotentRenameCheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(dst, conf);
    assertThrowsAny(() -> fm.renameTempFile(target(".missing.tmp"), dst, false));
    assertFalse(new File(dir, "offsets-12").exists());
    assertEquals(0, dir.list((d, n) -> n.endsWith(".tmp")).length);
  }

  private static void writeBytes(CheckpointFileManager fm, Path path, byte[] bytes) throws IOException {
    org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream out =
        fm.createAtomic(path, true);
    out.write(bytes);
    out.close();
  }

  private interface ThrowingRunnable {
    void run() throws Throwable;
  }

  private static Throwable assertThrowsAny(ThrowingRunnable r) {
    try {
      r.run();
    } catch (Throwable t) {
      return t;
    }
    throw new AssertionError("expected an exception but none was thrown");
  }
}
