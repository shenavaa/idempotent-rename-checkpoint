// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.pilot;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Properties;

/** One role in a bounded, multi-process experiment. Normally launched by scripts/run-multi-client.sh. */
public final class MultiClientPilot {
  private MultiClientPilot() { }

  public static void main(String[] args) throws Exception {
    if (args.length < 2 || args.length > 3) throw new IllegalArgumentException("Expect stage, path and optional confirmation");
    String stage = args[0];
    if (stage.equals("init")) {
      if (args.length != 3) throw new IllegalArgumentException("init requires a mode");
      System.out.println(PilotRun.create(Path.of(args[1]), args[2]).root);
      return;
    }
    PilotRun r = PilotRun.open(Path.of(args[1]));
    boolean reconcile = stage.equals("reconcile");
    if (args.length != (reconcile ? 3 : 2)) throw new IllegalArgumentException("Unexpected arguments for " + stage);
    if (reconcile && !r.id.equals(args[2])) throw new IOException("Reconciliation requires this run's exact UUID");
    String role = switch (stage) {
      case "owner", "crash", "confirm-crash", "rollback" -> "a";
      case "peer", "inspect", "reconcile", "resume" -> "b";
      default -> throw new IllegalArgumentException("Unknown stage: " + stage);
    };
    try {
      if (!stage.equals("owner") && !stage.equals("peer")) PilotNode.verify(r, role);
      long startNanos = System.nanoTime();
      switch (stage) {
        case "owner", "peer" -> {
          boolean first = stage.equals("owner");
          r.claim(stage);
          PilotNode.register(r, role, first ? "b" : "a");
          if (first) {
            PilotWrites.owner(r);
            r.await("peer-done");
            PilotStream.seed(r);
            r.signal("seed-done");
          } else {
            PilotWrites.peer(r);
            r.signal("peer-done");
          }
        }
        case "crash" -> {
          r.claim(stage, "peer-done", "seed-done");
          PilotStream.crash(r);
          throw new IOException("Crash phase returned without interrupting the disposable writer");
        }
        case "confirm-crash" -> {
          // Called only when the launcher observes exit 73 from the crash process on this client.
          r.claim(stage, "started-crash", "stream-crash-point");
          r.signal("crash-exited");
        }
        case "inspect" -> {
          r.claim(stage, "peer-done", "crash-exited");
          PilotStream.orphan(r);
          r.signal("orphan-verified");
          System.out.println("Blocked as expected. Leave files intact until both clients have stopped."
              + "\nMarker: " + PilotStream.orphanMarker(r) + "\nRun confirmation: " + r.id);
        }
        case "reconcile" -> {
          r.claim(stage, "orphan-verified", "crash-exited", "seed-done", "peer-done");
          // With identity-carrying claims the operator removes nothing. This stage only confirms,
          // read-only, that the halted owner's pair is still in place and names the seed query, so
          // that the following resume stage demonstrably takes it over rather than finding it gone.
          PilotStream.verifyBeforeRemoval(r);
          Path marker = PilotStream.orphanMarker(r);
          Path claim = PilotStream.orphanClaim(r);
          if (claim.equals(marker) || !claim.startsWith(r.root)
              || !Files.isRegularFile(claim, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Expected the halted owner's claim beside " + marker);
          }
          String text = PilotStream.claimText(r);
          if (!text.contains("lock=fcntl\n")) {
            throw new IOException("The halted owner recorded no lock; automatic takeover is not possible: " + text);
          }
          System.out.println("Reservation left in place for the owner's restart to take over.\nClaim: " + claim
              + "\n" + text.strip().replace("\n", "\n  "));
          r.signal("reconciled");
        }
        case "resume" -> {
          r.claim(stage, "reconciled");
          PilotStream.resume(r);
          r.signal("resumed");
        }
        case "rollback" -> {
          r.claim(stage, "resumed");
          PilotStream.rollback(r);
          r.signal("rolled-back");
        }
        default -> throw new AssertionError(stage);
      }
      Files.writeString(r.entry("ms-" + stage), Long.toString((System.nanoTime() - startNanos) / 1_000_000),
          StandardOpenOption.CREATE_NEW);
      if (stage.equals("rollback")) {
        writeReport(r);
        System.out.println("PASS (" + r.mode + "): " + r.root.resolve("report.properties"));
      }
    } catch (Exception failure) {
      try {
        r.signal("failed-" + role);
      } catch (IOException secondary) {
        failure.addSuppressed(secondary);
      }
      throw failure;
    }
  }

  private static void writeReport(PilotRun r) throws IOException {
    Properties p = new Properties();
    p.setProperty("result", "PASS");
    p.setProperty("mode", r.mode.equals("mounted") ? "two-linux-nfs-clients" : "local-process-rehearsal");
    p.setProperty("run.id", r.id);
    String[] a = PilotNode.read(r, "a"), b = PilotNode.read(r, "b");
    p.setProperty("client.a.fingerprint", a[0]);
    p.setProperty("client.b.fingerprint", b[0]);
    p.setProperty("client.a.race.pid", a[2]);
    p.setProperty("client.b.race.pid", b[2]);
    p.setProperty("filesystem.type", a[1]);
    p.setProperty("manager.sha256", a[3]);
    p.setProperty("pilot.sha256", a[4]);
    p.setProperty("spark.version", a[5]);
    p.setProperty("hadoop.version", a[6]);
    p.setProperty("java.major.version", a[7]);
    p.setProperty("fault", "simulated lost data-rename reply; separate writer JVM halted before offset rename");
    for (String event : new String[] {"peer-done", "seed-done", "crash-exited", "orphan-verified",
        "reconciled", "resumed", "rolled-back"}) {
      r.require(event);
      p.setProperty("check." + event, "PASS");
    }
    for (String stage : new String[] {"owner", "peer", "confirm-crash", "inspect", "reconcile", "resume", "rollback"}) {
      p.setProperty("duration.ms." + stage, Files.readString(r.entry("ms-" + stage)));
    }
    Path pending = r.root.resolve(".report-in-progress"), report = r.root.resolve("report.properties");
    if (!Files.notExists(report, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Refusing to replace report: " + report);
    try (var out = Files.newBufferedWriter(pending, StandardOpenOption.CREATE_NEW)) {
      p.store(out, "Pilot evidence; a rehearsal is not a two-host mount test");
    }
    // A truncated write must never be mistaken for a completed PASS report.
    Files.move(pending, report, StandardCopyOption.ATOMIC_MOVE);
  }
}
