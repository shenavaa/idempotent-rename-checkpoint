package com.example.idempotentfs.spark;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;

/** The prototype must satisfy the same contract as the stock manager when no reply is lost. */
public class IdempotentRenameContractTest extends CheckpointFileManagerContractTest {
  @Override
  protected CheckpointFileManager create(Path path, Configuration conf) {
    return new IdempotentRenameCheckpointFileManager(path, conf);
  }
}
