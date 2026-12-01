package com.example.idempotentfs.spark;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager;

/** Upstream/EMR stock behaviour: the reference the new manager must match. */
public class StockFileSystemManagerContractTest extends CheckpointFileManagerContractTest {
  @Override
  protected CheckpointFileManager create(Path path, Configuration conf) {
    return new FileSystemBasedCheckpointFileManager(path, conf);
  }
}
