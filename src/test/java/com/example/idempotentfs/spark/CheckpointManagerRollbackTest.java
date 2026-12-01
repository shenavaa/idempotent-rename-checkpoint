// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;

import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.example.idempotentfs.spark.StreamingFaultHarness.Outcome;
import com.example.idempotentfs.spark.StreamingFaultHarness.Shape;

/** A stateful query crosses both an upgrade and a rollback with the same checkpoint. */
public class CheckpointManagerRollbackTest {
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  @After
  public void disarm() {
    LostReplyFileSystem.reset(false);
  }

  @Test
  public void switchingBackToStockResumesVerifiedState() throws Exception {
    File root = temp.newFolder();
    Outcome out = new Outcome();
    for (String manager : new String[] {StreamingFaultHarness.STOCK,
        StreamingFaultHarness.IDEMPOTENT, StreamingFaultHarness.STOCK}) {
      boolean inject = manager.equals(StreamingFaultHarness.IDEMPOTENT);
      LostReplyFileSystem.reset(inject);
      try (StreamingFaultHarness harness = new StreamingFaultHarness(root, "lostreplycrc", manager)) {
        harness.run(Shape.STATE_HDFS, 1, i -> { }, out);
      }
      assertFalse("start/restart with " + manager + ": " + out.rootCause(), out.failed());
      if (inject) assertTrue("no lost replies exercised", LostReplyFileSystem.injected.get() > 0);
      assertNull(StreamingFaultHarness.wrongResult(Shape.STATE_HDFS, out, out.runs));
    }
    assertEquals(3, out.runs);
  }
}
