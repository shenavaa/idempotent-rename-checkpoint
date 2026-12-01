// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.pilot;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** A fresh, disposable run. Coordination is by single-use, zero-payload directories on the mount. */
final class PilotRun {
  static final String PREFIX = "checkpoint-pilot-";
  private static final String MAGIC = "checkpoint-pilot-v1";
  private static final String MANIFEST = ".pilot-run";
  final Path root;
  final String id;
  final String mode;
  private final long timeoutMs;

  private PilotRun(Path root, String id, String mode, long timeoutMs) {
    this.root = root;
    this.id = id;
    this.mode = mode;
    this.timeoutMs = timeoutMs;
  }

  static PilotRun create(Path parent, String mode) throws IOException {
    validateMode(mode);
    Path base = parent.toRealPath();
    if (base.getParent() == null || !Files.isDirectory(base)) {
      throw new IOException("Use an existing, dedicated scratch directory, not a filesystem root");
    }
    String id = UUID.randomUUID().toString();
    Path root = Files.createDirectory(base.resolve(PREFIX + id)); // never use or clear an existing run
    Files.createDirectory(root.resolve("control"));
    Files.writeString(root.resolve(MANIFEST), MAGIC + "\n" + id + "\n" + mode + "\n",
        StandardOpenOption.CREATE_NEW);
    return open(root);
  }

  static PilotRun open(Path path) throws IOException {
    Path input = path.toAbsolutePath().normalize();
    if (Files.isSymbolicLink(input)) throw new IOException("Run directory cannot be a symlink");
    Path root = input.toRealPath();
    Path file = root.resolve(MANIFEST);
    if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 128
        || !Files.isDirectory(root.resolve("control"), LinkOption.NOFOLLOW_LINKS)) {
      throw new IOException("Not an initialized pilot run: " + root);
    }
    String[] fields = Files.readString(file).split("\n", -1);
    if (fields.length != 4 || !fields[0].equals(MAGIC) || !fields[3].isEmpty()
        || !fields[1].matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
        || !root.getFileName().toString().equals(PREFIX + fields[1])) {
      throw new IOException("Invalid pilot manifest in " + root);
    }
    validateMode(fields[2]);
    int seconds = Integer.parseInt(System.getenv().getOrDefault("PILOT_TIMEOUT_SECONDS", "180"));
    if (seconds < 1 || seconds > 1800) throw new IOException("PILOT_TIMEOUT_SECONDS must be 1..1800");
    return new PilotRun(root, fields[1], fields[2], TimeUnit.SECONDS.toMillis(seconds));
  }

  private static void validateMode(String mode) throws IOException {
    if (!mode.equals("mounted") && !mode.equals("rehearsal")) throw new IOException("Unknown pilot mode: " + mode);
  }

  Path entry(String name) {
    if (!name.matches("[a-z][a-z0-9-]{0,63}")) throw new IllegalArgumentException("Invalid control name: " + name);
    return root.resolve("control").resolve(name);
  }

  void signal(String name) throws IOException {
    try {
      Files.createDirectory(entry(name)); // exists means a duplicate phase, not permission to continue
    } catch (FileAlreadyExistsException e) {
      throw new IOException("Duplicate pilot event: " + name + " (use a new run, not a retry)", e);
    }
  }

  boolean has(String name) {
    return Files.isDirectory(entry(name), LinkOption.NOFOLLOW_LINKS);
  }

  void require(String name) throws IOException {
    if (!has(name)) throw new IOException("Required pilot event not present: " + name);
  }

  void claim(String name, String... prerequisites) throws IOException {
    if (has("failed-a") || has("failed-b")) throw new IOException("Pilot already failed; keep evidence and use a new run");
    for (String prerequisite : prerequisites) require(prerequisite);
    signal("started-" + name);
  }

  void await(String name) throws IOException {
    long start = System.nanoTime();
    while (!has(name)) {
      if (has("failed-a") || has("failed-b")) throw new IOException("Another pilot process failed: " + root);
      if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) >= timeoutMs) {
        throw new IOException("Timed out waiting for " + name + " in " + root);
      }
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted waiting for " + name, e);
      }
    }
  }
}
