// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Serializes publication of one basename by cooperating managers on a shared POSIX mount. */
final class CheckpointRenameGuard implements Closeable {
  private final Path marker;
  private boolean released;

  private CheckpointRenameGuard(Path marker) {
    this.marker = marker;
  }

  static CheckpointRenameGuard acquire(Path destination) throws IOException {
    // Bound the marker length even for a NAME_MAX-length destination. The parent scopes the hash.
    String name = destination.getFileName().toString();
    String digest;
    try {
      byte[] hash = MessageDigest.getInstance("SHA-256").digest(name.getBytes(StandardCharsets.UTF_8));
      digest = HexFormat.of().formatHex(hash);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is required by Java", e);
    }
    Path marker = destination.resolveSibling(".checkpoint-rename-" + digest + ".lock");
    try {
      Files.createFile(marker); // atomic CREATE_NEW, not an exists()-then-create sequence
    } catch (FileAlreadyExistsException e) {
      // Not evidence of an already-committed Spark batch. No timeout/lease stealing: a paused
      // writer can still own the marker. A crash or lost CREATE reply needs operator intervention.
      throw new IOException("Checkpoint rename already reserved for " + destination + " at " + marker, e);
    } catch (IOException e) {
      throw new IOException("Cannot establish checkpoint reservation " + marker, e);
    }
    return new CheckpointRenameGuard(marker);
  }

  @Override
  public synchronized void close() throws IOException {
    if (released) return;
    released = true;
    try {
      Files.delete(marker);
    } catch (IOException e) {
      // Never retry an ambiguous unlink: a later writer might already own this name.
      throw new IOException("Cannot confirm release of checkpoint reservation " + marker, e);
    }
  }
}
