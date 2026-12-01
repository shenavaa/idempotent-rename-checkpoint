// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager;

/** Run the same observations against Spark's FileSystem-based implementation. */
public final class StockFileSystemManagerContractTest extends CheckpointFileManagerContractTest {
  @Override
  protected Class<? extends CheckpointFileManager> managerClass() {
    return FileSystemBasedCheckpointFileManager.class;
  }
}
