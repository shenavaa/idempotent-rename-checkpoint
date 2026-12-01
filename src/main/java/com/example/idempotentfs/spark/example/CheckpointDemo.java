// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.example;

import java.util.concurrent.TimeUnit;

import org.apache.spark.SparkConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

import com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager;

/**
 * Sample application: a stateless Structured Streaming query (rate source to Parquet), whose
 * checkpoint and output live on a directory of a shared filesystem (or any local path).
 *
 * <p>It sets {@code spark.sql.streaming.checkpointFileManagerClass} to
 * {@link IdempotentRenameCheckpointFileManager}, so the checkpoint tolerates lost RENAME replies.
 * Pass {@code --conf spark.sql.streaming.checkpointFileManagerClass=...} on the command line to
 * override it (for example with the stock class, to compare).
 *
 * <pre>
 *   spark-submit --class com.example.idempotentfs.spark.example.CheckpointDemo \
 *     idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar /mnt/shared/demo/checkpoint /mnt/shared/demo/output [seconds]
 * </pre>
 *
 * <p>Arguments: checkpoint directory, output directory, and optionally how many seconds to run
 * before stopping (default: run until killed). Stops with a non-zero exit code if the query fails.
 */
public final class CheckpointDemo {

  private static final String MANAGER_CONF = "spark.sql.streaming.checkpointFileManagerClass";

  private CheckpointDemo() {
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 2 || args.length > 3) {
      System.err.println("usage: CheckpointDemo <checkpointDir> <outputDir> [seconds]");
      System.exit(2);
    }
    String checkpointDir = args[0];
    String outputDir = args[1];
    Long seconds = args.length == 3 ? Long.valueOf(args[2]) : null;

    // A --conf given on the spark-submit command line wins; otherwise use the idempotent manager.
    SparkConf conf = new SparkConf().setAppName("checkpoint-demo");
    if (!conf.contains(MANAGER_CONF)) {
      conf.set(MANAGER_CONF, IdempotentRenameCheckpointFileManager.class.getName());
    }
    SparkSession spark = SparkSession.builder().config(conf).getOrCreate();
    System.out.println("checkpoint file manager: " + spark.conf().get(MANAGER_CONF));

    // Stateless on purpose: an append-mode aggregation needs a watermark, and the point of the
    // sample is the checkpoint. Every micro-batch writes new Parquet files and commits offsets.
    Dataset<Row> events = spark.readStream()
        .format("rate")
        .option("rowsPerSecond", "100")
        .load()
        .select(functions.col("timestamp"), functions.col("value"),
            functions.expr("value % 10").as("bucket"));

    StreamingQuery query = events.writeStream()
        .format("parquet")
        .outputMode("append")
        .option("path", outputDir)
        .option("checkpointLocation", checkpointDir)
        .trigger(Trigger.ProcessingTime("10 seconds"))
        .start();

    if (seconds == null) {
      query.awaitTermination();
    } else {
      query.awaitTermination(TimeUnit.SECONDS.toMillis(seconds));
      query.stop();
    }
    if (query.exception().isDefined()) {
      System.err.println("query failed: " + query.exception().get());
      System.exit(1);
    }
    System.out.println("last batch: " + query.lastProgress());
    spark.stop();
  }
}
