// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.pilot;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Checks the run protocol without ever starting a Spark application or a second host. */
public class PilotProtocolTest {
  @Rule public final TemporaryFolder scratch = new TemporaryFolder();

  @Test public void allocatesFreshRunsAndNeverAdoptsAnExistingCheckpoint() throws Exception {
    Path parent = scratch.getRoot().toPath();
    Path existing = Files.writeString(parent.resolve("keep"), "untouched");
    PilotRun a = PilotRun.create(parent, "rehearsal"), b = PilotRun.create(parent, "rehearsal");
    assertNotEquals(a.root, b.root);
    assertEquals(a.id, PilotRun.open(a.root).id);
    assertEquals("untouched", Files.readString(existing));
    assertThrows(IOException.class, () -> PilotRun.open(parent));
    Path alias = Files.createSymbolicLink(parent.resolve("alias"), a.root);
    assertThrows(IOException.class, () -> PilotRun.open(alias));
    assertThrows(IOException.class, () -> PilotRun.create(parent, "production"));
  }

  @Test public void stagesRequireEvidenceAndCannotRunTwice() throws Exception {
    PilotRun r = PilotRun.create(scratch.getRoot().toPath(), "rehearsal");
    assertThrows(IOException.class, () -> r.claim("resume", "reconciled"));
    assertFalse(r.has("started-resume"));
    r.signal("reconciled");
    r.claim("resume", "reconciled");
    assertTrue(r.has("started-resume"));
    assertThrows(IOException.class, () -> r.claim("resume", "reconciled"));
    r.signal("failed-a");
    assertThrows(IOException.class, () -> r.await("missing"));
    assertThrows(IOException.class, () -> r.claim("rollback"));
    assertThrows(IllegalArgumentException.class, () -> r.signal("../escape"));
  }

  @Test public void reconcileRequiresConfirmationOfThisExactRun() throws Exception {
    PilotRun r = PilotRun.create(scratch.getRoot().toPath(), "rehearsal");
    assertThrows(IOException.class, () -> MultiClientPilot.main(new String[] {"reconcile", r.root.toString(), "yes"}));
    assertFalse(r.has("reconciled"));
    assertFalse(r.has("started-reconcile"));
  }
}
