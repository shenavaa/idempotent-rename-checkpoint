// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.example.idempotentfs.spark.StreamingFaultHarness.Outcome;
import com.example.idempotentfs.spark.StreamingFaultHarness.Shape;

/**
 * Random lost replies on every checkpoint rename, for every query shape, on both the plain and the
 * checksum file system, with restarts between batches. Seeded, so a failure can be replayed.
 *
 * <p>Size with -Dsoak.seeds=N (default 2), -Dsoak.restarts=N (default 5), -Dsoak.probability=P
 * (default 0.3). A failure message names the seed, shape and scheme.
 */
public class RandomLostReplySoakTest {

  private static final int SEEDS = Integer.getInteger("soak.seeds", 2);
  private static final int RESTARTS = Integer.getInteger("soak.restarts", 5);
  private static final double PROBABILITY = Double.parseDouble(System.getProperty("soak.probability", "0.3"));

  private File dir;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(new File("target").getAbsoluteFile().toPath(), "ckpt-soak").toFile();
    LostReplyFileSystem.reset(false);
  }

  @After
  public void tearDown() {
    LostReplyFileSystem.reset(false);
  }

  @Test
  public void idempotentManagerSurvivesRandomLostReplies() throws Exception {
    List<String> problems = new ArrayList<>();
    int totalInjected = 0;
    for (int seed = 1; seed <= SEEDS; seed++) {
      for (String scheme : new String[] {"lostreply", "lostreplycrc"}) {
        for (Shape shape : Shape.values()) {
          String name = "seed" + seed + "-" + scheme + "-" + shape;
          File root = new File(dir, name);
          final int s = seed;
          Outcome out;
          try (StreamingFaultHarness h = new StreamingFaultHarness(root, scheme, StreamingFaultHarness.IDEMPOTENT)) {
            LostReplyFileSystem.reset(true);
            LostReplyFileSystem.probability = PROBABILITY;
            LostReplyFileSystem.setSeed(s * 1_000L + shape.ordinal());
            out = h.run(shape, RESTARTS, i -> { });
          }
          int injected = LostReplyFileSystem.injected.get();
          totalInjected += injected;
          String wrong = out.failed() ? "failed in run " + out.firstFailedRun + ": " + out.rootCause()
              : StreamingFaultHarness.wrongResult(shape, out, RESTARTS);
          List<String> leftovers = StreamingFaultHarness.leftoverTempFiles(root);
          if (wrong == null && !leftovers.isEmpty()) {
            wrong = "temp files left: " + leftovers;
          }
          System.out.println("SOAK " + name + " injected=" + injected + " result=" + (wrong == null ? "ok" : wrong));
          if (wrong != null) {
            problems.add(name + " (injected " + injected + "): " + wrong);
          }
        }
      }
    }
    assertTrue("too few lost replies to mean anything: " + totalInjected, totalInjected > 20);
    assertEquals("problems: " + problems, 0, problems.size());
  }
}
