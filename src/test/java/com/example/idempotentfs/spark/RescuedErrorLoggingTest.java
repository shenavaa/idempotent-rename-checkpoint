package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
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
      IdempotentRenameCheckpointFileManager fm = newManager();
      fm.refreshDirectory(new Path(readOnly.getAbsolutePath()), "target-name");
    } finally {
      readOnly.setWritable(true);
    }
    LogEvent e = find("Could not create probe file");
    assertEquals(Level.WARN, e.getLevel());
    assertNotNull("stack trace must be attached", e.getThrown());
  }

  /** The inode cannot be read on a path that does not exist: falls back, and says so at WARN. */
  @Test
  public void unreadableInodeIsLoggedOnceAsWarnWithCause() throws Exception {
    IdempotentRenameCheckpointFileManager fm = newManager();
    Path missing = new Path(new File(dir, "no-such-file").getAbsolutePath());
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
