// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.Level;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Every error the manager rescues must reach the log at WARN, with its stack trace, so that an
 * operator can see that recovery happened or was attempted. Log output is captured with a Log4j 2
 * appender (the test classpath's SLF4J backend).
 */
public class RescuedErrorLoggingTest {

  private static final String LOGGER = IdempotentRenameCheckpointFileManager.class.getName();

  private final List<LogEvent> events = new ArrayList<>();
  private CaptureAppender appender;
  private File dir;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(Paths.get("target").toAbsolutePath(), "ckpt-logging").toFile();
    // Spark starts its logging on first use and reconfigures Log4j at that point, which drops any
    // appender attached before. A plain atomic write (which logs) makes that happen first.
    Path warm = new Path(new File(dir, "warm-up").getAbsolutePath());
    CheckpointFileManager stock = new FileSystemBasedCheckpointFileManager(warm, new Configuration());
    org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream out =
        stock.createAtomic(warm, false);
    out.write(1);
    out.close();
    appender = new CaptureAppender(events);
    appender.start();
    Configurator.setLevel(LOGGER, Level.DEBUG);
    LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
    ctx.getConfiguration().getLoggerConfig(LOGGER).addAppender(appender, null, null);
    ctx.updateLoggers();
  }

  @After
  public void tearDown() {
    LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
    ctx.getConfiguration().getLoggerConfig(LOGGER).removeAppender(appender.getName());
    ctx.updateLoggers();
    appender.stop();
    deleteRecursively(dir);
  }

  /** Probe creation fails in a read-only directory: WARN with the cause, not DEBUG. */
  @Test
  public void failedProbeCreateIsLoggedAsWarnWithStackTrace() throws Exception {
    File readOnly = new File(dir, "readonly");
    assertTrue(readOnly.mkdir());
    assertTrue(readOnly.setWritable(false));
    try {
      // As root, write permission is not enforced and the probe would succeed: nothing to log.
      assumeFalse(readOnly.canWrite());
      IdempotentRenameCheckpointFileManager fm = newManager();
      fm.refreshDirectory(new Path(readOnly.getAbsolutePath()), "target-name");
    } finally {
      readOnly.setWritable(true);
    }
    LogEvent e = find("Could not create probe file");
    assertEquals(Level.WARN, e.getLevel());
    assertNotNull("stack trace must be attached", e.getThrown());
  }

  /** The inode cannot be read below a regular file (ENOTDIR): falls back, and says so at WARN. */
  @Test
  public void unreadableInodeIsLoggedOnceAsWarnWithCause() throws Exception {
    IdempotentRenameCheckpointFileManager fm = newManager();
    // A path below a regular file fails with ENOTDIR: an unreadable inode, not a missing file.
    File plain = new File(dir, "plain-file");
    assertTrue(plain.createNewFile());
    Path missing = new Path(new File(plain, "child").getAbsolutePath());
    assertEquals(null, fm.inodeOf(missing));
    LogEvent first = find("Cannot read inode of");
    assertEquals(Level.WARN, first.getLevel());
    assertNotNull(first.getThrown());

    // The second failure is not repeated at WARN (it would flood the log on every rename).
    events.clear();
    assertEquals(null, fm.inodeOf(missing));
    for (LogEvent e : events) {
      assertFalse("second failure must not repeat at WARN", e.getLevel() == Level.WARN
          && e.getMessage().getFormattedMessage().startsWith("Cannot read inode of"));
    }
  }

  /** A missing file is what a failed rename looks like: it must not be reported as an inode fallback. */
  @Test
  public void missingFileIsNotReportedAsInodeFallback() throws Exception {
    IdempotentRenameCheckpointFileManager fm = newManager();
    assertEquals(null, fm.inodeOf(new Path(new File(dir, "no-such-file").getAbsolutePath())));
    for (LogEvent e : events) {
      assertFalse("missing file must not be reported as an inode fallback",
          e.getMessage().getFormattedMessage().startsWith("Cannot read inode of"));
    }
  }

  /** A recovered lost reply is logged at WARN, with the stack trace of the rename failure. */
  @Test
  public void recoveredRenameIsLoggedAsWarnWithStackTrace() throws Exception {
    Configuration conf = new Configuration();
    conf.set("fs.lostreply.impl", LostReplyFileSystem.class.getName());
    Path path = new Path("lostreply://" + new File(dir, "offsets-0").getAbsolutePath());
    IdempotentRenameCheckpointFileManager fm = new IdempotentRenameCheckpointFileManager(path, conf);
    LostReplyFileSystem.reset(true);
    try {
      org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream out =
          fm.createAtomic(path, false);
      out.write("batch-0".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      out.close();
    } finally {
      LostReplyFileSystem.reset(false);
    }
    LogEvent e = find("Rename ");
    assertEquals(Level.WARN, e.getLevel());
    assertNotNull("stack trace must be attached", e.getThrown());
  }

  private IdempotentRenameCheckpointFileManager newManager() {
    Configuration conf = new Configuration();
    conf.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
    conf.setBoolean("fs.file.impl.disable.cache", true);
    return new IdempotentRenameCheckpointFileManager(
        new Path(dir.getAbsolutePath()), conf);
  }

  private LogEvent find(String prefix) {
    for (LogEvent e : events) {
      if (e.getMessage().getFormattedMessage().startsWith(prefix)) {
        return e;
      }
    }
    throw new AssertionError("no log event starting with \"" + prefix + "\"; captured "
        + events.size() + " events");
  }

  private static void deleteRecursively(File f) {
    File[] kids = f.listFiles();
    if (kids != null) {
      for (File k : kids) {
        deleteRecursively(k);
      }
    }
    f.setWritable(true);
    f.delete();
  }

  /** Collects events from the manager's logger. */
  private static final class CaptureAppender extends AbstractAppender {
    private final List<LogEvent> sink;

    CaptureAppender(List<LogEvent> sink) {
      super("capture-" + System.nanoTime(), null, null, true, null);
      this.sink = sink;
    }

    @Override
    public void append(LogEvent event) {
      sink.add(event.toImmutable());
    }
  }
}
