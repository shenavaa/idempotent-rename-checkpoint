// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.pilot;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.zip.CRC32;

import com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;

/** Two clients publishing through the real checkpoint manager on the same POSIX mount. */
public final class PilotWrites {
  private static final String READY = "race-repair-ready";
  private static final String RELEASE = "race-release";
  private static final String FINISHED = "race-owner-finished";
  private static final String TARGET = "batch-7";
  private static final byte[] OWNER = "owner checkpoint\n".getBytes(UTF_8);
  private static final byte[] CONTENDER = "peer contender\n".getBytes(UTF_8);
  private static final byte[] SIBLING = "peer sibling\n".getBytes(UTF_8);
  private static final int BYTES_PER_CHECKSUM = 512; // each payload fits in one CRC32 chunk

  private PilotWrites() { }

  static void owner(PilotRun r) throws Exception {
    var dir = Files.createDirectory(r.root.resolve("race")); // never reuse a previous race
    Path target = new Path(dir.resolve(TARGET).toUri());
    var fm = manager(target, OwnerLocalFileSystem.class);
    try (var fs = (OwnerLocalFileSystem) fm.fs()) {
      var gate = (LostAckRawFileSystem) fs.getRawFileSystem();
      gate.run = r;
      gate.data = target;
      gate.checksum = fs.getChecksumFile(target);
      long before = IdempotentRenameCheckpointFileManager.recoveredRenameCount();
      stage(fm, target, OWNER).close();
      require(gate.replyLost && gate.repairReleased, "Owner did not exercise lost reply and repair gate");
      require(IdempotentRenameCheckpointFileManager.recoveredRenameCount() == before + 1,
          "Owner did not confirm exactly one recovery");
    }
    r.signal(FINISHED);
  }

  static void peer(PilotRun r) throws Exception {
    r.await(READY);
    var dir = r.root.resolve("race");
    Path target = new Path(dir.resolve(TARGET).toUri());
    Path sibling = new Path(target.getParent(), "batch-8");
    String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(TARGET.getBytes(UTF_8)));
    var marker = dir.resolve(".checkpoint-rename-" + hash + ".lock");

    var fm = manager(target, PilotLocalFileSystem.class);
    try (var fs = (PilotLocalFileSystem) fm.fs()) {
      fs.setVerifyChecksum(true);
      IOException busy = failedClose(stage(fm, target, CONTENDER));
      if (busy instanceof FileAlreadyExistsException
          || !(busy.getCause() instanceof java.nio.file.FileAlreadyExistsException exists)
          || !marker.toString().equals(exists.getFile())) {
        throw new IOException("Expected a busy reservation for " + target, busy);
      }
      // Data is published, but the checksum move is still on the owner's stack.
      expectBytes(target, fs.getRawFileSystem().open(target), OWNER);
      stage(fm, sibling, SIBLING).close();
      verifyPublished(fm, fs, sibling, SIBLING);
      require(Files.isRegularFile(marker, NOFOLLOW_LINKS), "Peer no longer sees the owner's reservation");

      r.signal(RELEASE);
      r.await(FINISHED);
      verifyPublished(fm, fs, target, OWNER);
      require(Files.notExists(marker, NOFOLLOW_LINKS), "Owner reservation not released");

      IOException conflict = failedClose(stage(fm, target, CONTENDER));
      if (!(conflict instanceof FileAlreadyExistsException)
          || conflict.getCause() instanceof java.nio.file.FileAlreadyExistsException) {
        throw new IOException("Expected a committed checkpoint conflict for " + target, conflict);
      }
      verifyPublished(fm, fs, target, OWNER);
      require(Files.notExists(marker, NOFOLLOW_LINKS), "Committed conflict leaked a reservation");
    }
  }

  private static IdempotentRenameCheckpointFileManager manager(Path path,
      Class<? extends LocalFileSystem> fsClass) {
    Configuration conf = new Configuration(false);
    conf.set("fs.defaultFS", "file:///");
    conf.setClass("fs.file.impl", fsClass, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    conf.setInt("file.bytes-per-checksum", BYTES_PER_CHECKSUM);
    return new IdempotentRenameCheckpointFileManager(path, conf);
  }

  private static CancellableFSDataOutputStream stage(IdempotentRenameCheckpointFileManager fm,
      Path path, byte[] bytes) throws IOException {
    var out = fm.createAtomic(path, false);
    try {
      out.write(bytes);
      return out;
    } catch (IOException e) {
      out.cancel(); // do not publish a partial write
      throw e;
    }
  }

  /** Only a failure of close counts; a failure to create or write the private temp does not. */
  private static IOException failedClose(CancellableFSDataOutputStream staged) throws IOException {
    try {
      staged.close();
    } catch (IOException e) {
      return e;
    }
    throw new IOException("Unexpected successful no-overwrite commit");
  }

  private static void verifyPublished(IdempotentRenameCheckpointFileManager fm, LocalFileSystem fs,
      Path path, byte[] expected) throws IOException {
    // Hadoop can fall back to unchecked reads for a missing or malformed checksum header.
    // Check the entire sidecar ("crc\0", chunk size, single big-endian CRC), then read via Hadoop.
    Path sidecar = fs.getChecksumFile(path);
    CRC32 crc = new CRC32();
    crc.update(expected);
    byte[] expectedCrc = ByteBuffer.allocate(12).putInt(0x63726300).putInt(BYTES_PER_CHECKSUM)
        .putInt((int) crc.getValue()).array();
    require(Files.isRegularFile(fs.pathToFile(sidecar).toPath(), NOFOLLOW_LINKS), "Missing checksum: " + sidecar);
    expectBytes(sidecar, fs.getRawFileSystem().open(sidecar), expectedCrc);
    expectBytes(path, fm.open(path), expected);
  }

  private static void expectBytes(Path path, FSDataInputStream in, byte[] expected) throws IOException {
    try (in) {
      require(Arrays.equals(in.readNBytes(expected.length + 1), expected), "Unexpected bytes in " + path);
    }
  }

  private static void require(boolean condition, String message) throws IOException {
    if (!condition) throw new IOException(message);
  }

  /** Keep corruption evidence in place; LocalFileSystem normally quarantines it in an ancestor. */
  public static class PilotLocalFileSystem extends LocalFileSystem {
    public PilotLocalFileSystem() { }
    PilotLocalFileSystem(RawLocalFileSystem raw) { super(raw); }

    @Override
    public boolean reportChecksumFailure(Path path, FSDataInputStream data, long dataOffset,
        FSDataInputStream sums, long sumsOffset) {
      return false; // checksum checking stays enabled; there is no alternate local replica
    }
  }

  /** Hadoop constructs this uncached, checksummed file:// instance only for the owner. */
  public static final class OwnerLocalFileSystem extends PilotLocalFileSystem {
    public OwnerLocalFileSystem() { super(new LostAckRawFileSystem()); }
  }

  private static final class LostAckRawFileSystem extends RawLocalFileSystem {
    private PilotRun run;
    private Path data;
    private Path checksum;
    private boolean replyLost;
    private boolean repairReleased;

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
      if (replyLost && dst.equals(checksum)) {
        run.signal(READY); // inside the manager's repair, before the raw sidecar move
        run.await(RELEASE);
        repairReleased = true;
      }
      boolean moved = super.rename(src, dst);
      if (moved && !replyLost && dst.equals(data)) {
        replyLost = true;
        throw new FileNotFoundException("Simulated lost response after successful data rename to " + dst);
      }
      return moved;
    }
  }
}
