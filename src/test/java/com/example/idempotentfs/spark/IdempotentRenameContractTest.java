// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import org.apache.spark.sql.execution.streaming.CheckpointFileManager;

/** Exercise the manager a streaming application would select by configuration. */
public final class IdempotentRenameContractTest extends CheckpointFileManagerContractTest {
  @Override
  protected Class<? extends CheckpointFileManager> managerClass() {
    return IdempotentRenameCheckpointFileManager.class;
  }
}
