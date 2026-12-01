// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Reader and writer observations through the checkpoint API on a local filesystem, without faults. */
public abstract class CheckpointFileManagerContractTest {
  @Rule
  public final TemporaryFolder temp = TemporaryFolder.builder().assureDeletion().build();

  protected abstract Class<? extends CheckpointFileManager> managerClass();

  private CheckpointFileManager manager;
  private Path root;

  @Before
  public void selectManager() {
    root = new Path(temp.getRoot().getAbsolutePath(), "checkpoint");
    Configuration conf = new Configuration(false);
    conf.set("fs.defaultFS", "file:///");
    conf.setClass("fs.file.impl", LocalFileSystem.class, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    conf.set("spark.sql.streaming.checkpointFileManagerClass", managerClass().getName());
    manager = CheckpointFileManager.create(root, conf);
    assertEquals(managerClass(), manager.getClass());
  }

  @Test
  public void creatingTheRootReturnsAQualifiedPathAndPreservesExistingData() throws IOException {
    assertTrue(manager.isLocal());
    assertFalse(manager.exists(root));
    Path qualified = manager.createCheckpointDirectory();
    assertEquals("file", qualified.toUri().getScheme());
    assertEquals(root.toUri().getPath(), qualified.toUri().getPath());
    Path marker = new Path(qualified, "marker");
    publish(marker, 7);
    assertEquals(qualified, manager.createCheckpointDirectory());
    assertArrayEquals(new byte[] {7}, read(new Path(root, "marker")));
  }

  @Test
  public void flushDoesNotPublishAPrefix() throws IOException {
    Path entry = new Path(manager.createCheckpointDirectory(), "offset");
    try (CancellableFSDataOutputStream out = manager.createAtomic(entry, false)) {
      out.write(0);
      out.flush();
      assertFalse(manager.exists(entry));
      assertThrows(FileNotFoundException.class, () -> read(entry));
      out.write(255);
    }
    assertArrayEquals(new byte[] {0, (byte) 255}, read(entry));
  }

  @Test
  public void cancelledCreateLeavesTheNameAvailableForRetry() throws IOException {
    Path entry = new Path(manager.createCheckpointDirectory(), "manifest");
    CancellableFSDataOutputStream attempt = manager.createAtomic(entry, false);
    attempt.write(31);
    attempt.cancel();
    assertFalse(manager.exists(entry));
    publish(entry, 32);
    assertArrayEquals(new byte[] {32}, read(entry));
  }

  @Test
  public void readersSeeOldBytesUntilTheReplacementCommits() throws IOException {
    Path entry = new Path(manager.createCheckpointDirectory(), "snapshot");
    publish(entry, 8);
    CancellableFSDataOutputStream abandoned = manager.createAtomic(entry, true);
    abandoned.write(9);
    abandoned.cancel();
    assertArrayEquals(new byte[] {8}, read(entry));

    try (CancellableFSDataOutputStream next = manager.createAtomic(entry, true)) {
      next.write(new byte[] {10, 11});
      next.flush();
      assertArrayEquals(new byte[] {8}, read(entry));
    }
    assertArrayEquals(new byte[] {10, 11}, read(entry));
  }

  @Test
  public void firstCommitWinsAgainstPendingAndSubsequentCreates() throws IOException {
    Path entry = new Path(manager.createCheckpointDirectory(), "commit");
    CancellableFSDataOutputStream pending = manager.createAtomic(entry, false);
    pending.write(40);
    publish(entry, 41);
    assertThrows(FileAlreadyExistsException.class, pending::close);
    assertThrows(FileAlreadyExistsException.class, () -> publish(entry, 42));
    assertArrayEquals(new byte[] {41}, read(entry));
  }

  @Test
  public void filteredListingAndRecursiveDeleteStayWithinOneDirectory() throws IOException {
    Path logs = new Path(root, "logs");
    Path nested = new Path(logs, "archive/part");
    manager.mkdirs(nested);
    assertTrue(manager.exists(nested));
    publish(new Path(nested, "old.delta"), 1);
    publish(new Path(logs, "latest.delta"), 2);
    Path sibling = new Path(root, "latest.delta");
    publish(sibling, 3);

    assertEquals(List.of("archive", "latest.delta"), names(manager.list(logs)));
    assertEquals(List.of("latest.delta"),
        names(manager.list(logs, p -> p.getName().endsWith(".delta"))));
    manager.delete(logs);
    assertFalse(manager.exists(logs));
    manager.delete(logs);
    assertArrayEquals(new byte[] {3}, read(sibling));
  }

  private void publish(Path path, int value) throws IOException {
    try (CancellableFSDataOutputStream out = manager.createAtomic(path, false)) {
      out.write(value);
    }
  }

  private byte[] read(Path path) throws IOException {
    try (FSDataInputStream in = manager.open(path)) {
      return in.readAllBytes();
    }
  }

  private static List<String> names(FileStatus[] entries) {
    return Arrays.stream(entries).map(s -> s.getPath().getName()).sorted().toList();
  }
}
