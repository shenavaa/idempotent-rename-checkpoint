// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.pilot;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

import com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager;
import org.apache.hadoop.util.VersionInfo;

/** Prevent localhost, two copies of a local directory, or mismatched builds being labeled as a mount pass. */
final class PilotNode {
  private PilotNode() { }

  private static String digest(byte[] bytes) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }

  private static String artifact(Class<?> type) throws Exception {
    Path file = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
    if (!Files.isRegularFile(file)) throw new IOException("Launch using packaged JARs, not loose classes: " + file);
    return digest(Files.readAllBytes(file));
  }

  // One boot ID per Linux kernel, even when two aliases, containers or users share that kernel.
  // Only a run-salted fingerprint goes in the report, never the host name or raw boot identifier.
  private static String fingerprint(PilotRun r) throws Exception {
    Path linuxId = Path.of("/proc/sys/kernel/random/boot_id");
    String identity;
    if (Files.isRegularFile(linuxId)) {
      identity = Files.readString(linuxId).trim();
      if (!identity.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")) {
        throw new IOException("Cannot identify the kernel for client validation");
      }
    } else {
      if (r.mode.equals("mounted")) throw new IOException("Mounted pilot requires two Linux clients with boot IDs");
      identity = "local-rehearsal"; // never claim physical host evidence from rehearsal mode
    }
    return digest((r.id + ":" + identity).getBytes(StandardCharsets.UTF_8));
  }

  private static String[] describe(PilotRun r) throws Exception {
    String fs = Files.getFileStore(r.root).type().toLowerCase(Locale.ROOT);
    if (r.mode.equals("mounted") && !List.of("nfs", "nfs4").contains(fs)) {
      throw new IOException("Mounted validation requires an NFS/NFS4 scratch directory, found " + fs);
    }
    return new String[] { fingerprint(r), fs, Long.toString(ProcessHandle.current().pid()),
        artifact(IdempotentRenameCheckpointFileManager.class), artifact(PilotNode.class),
        org.apache.spark.package$.MODULE$.SPARK_VERSION(), VersionInfo.getVersion(),
        Integer.toString(Runtime.version().feature()), digest(r.root.toString().getBytes(StandardCharsets.UTF_8)) };
  }

  static void register(PilotRun r, String role, String other) throws Exception {
    String[] local = describe(r);
    Files.write(r.entry("info-" + role), List.of(local), StandardOpenOption.CREATE_NEW);
    r.signal("identified-" + role);
    r.await("identified-" + other);
    String[] remote = read(r, other);
    if (local[0].equals(remote[0])) {
      if (r.mode.equals("mounted")) throw new IOException("Both clients share a kernel");
      if (local[2].equals(remote[2])) throw new IOException("Clients share a process");
    }
    for (int i : new int[] {1, 3, 4, 5, 6, 7, 8}) {
      if (!local[i].equals(remote[i])) throw new IOException("Clients disagree on filesystem, build, runtime or run path");
    }
  }

  static String[] read(PilotRun r, String role) throws IOException {
    List<String> info = Files.readAllLines(r.entry("info-" + role));
    if (info.size() != 9) throw new IOException("Incomplete client identity: " + role);
    return info.toArray(String[]::new);
  }

  static void verify(PilotRun r, String role) throws Exception {
    String[] saved = read(r, role), now = describe(r);
    for (int i = 0; i < now.length; i++) {
      if (i != 2 && !saved[i].equals(now[i])) throw new IOException("Role " + role + " changed client or build");
    }
  }
}
