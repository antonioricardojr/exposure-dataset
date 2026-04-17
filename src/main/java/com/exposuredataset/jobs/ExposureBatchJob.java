package com.exposuredataset.jobs;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.to_timestamp;

/**
 * Standalone Spark batch job:
 * - Reads raw session JSON (newline-delimited) from a landing zone (local dir now; later s3://...).
 * - Reads experiment assignments (small dim) from a snapshot file and broadcast-joins.
 * - Deduplicates first exposure per user+experiment and writes partitioned Parquet.
 *
 * Example (local):
 *   mvn -DskipTests package
 *   spark-submit --class com.exposuredataset.jobs.ExposureBatchJob target/exposure-dataset-1.0.0.jar \
 *     --rawInput data/raw/user-sessions --assignments data/dim/experiment-assignments/current/assignments.csv --output data/curated/exposure-output
 */
public final class ExposureBatchJob {

    public static void main(String[] args) {
        Args a = Args.parse(args);

        SparkSession spark = SparkSession.builder()
                .appName("exposure-dataset-batch")
                .master(a.master)
                .config("spark.sql.shuffle.partitions", a.shufflePartitions)
                .getOrCreate();

        try {
            Dataset<Row> sessions = spark.read()
                    .option("recursiveFileLookup", "true")
                    .json(a.rawInput);

            Dataset<Row> assignments = spark.read()
                    .option("header", "true")
                    .csv(a.assignmentsCsv)
                    .select(
                            col("userId").alias("userId"),
                            col("experimentId").alias("experimentId"),
                            col("variant").alias("variant"))
                    .hint("broadcast");

            Dataset<Row> s = sessions.alias("s");
            Dataset<Row> d = assignments.alias("d");

            Column joinCond = col("s.userId").equalTo(col("d.userId"))
                    .and(col("s.featureId").equalTo(col("d.variant")));

            Dataset<Row> joined = s.join(d, joinCond, "inner");

            Dataset<Row> projected = joined.select(
                    col("s.eventId").alias("event_id"),
                    col("s.userId").alias("user_id"),
                    col("s.sessionId").alias("session_id"),
                    col("s.featureId").alias("feature_id"),
                    col("s.action").alias("action"),
                    col("s.eventTimestamp").alias("event_timestamp"),
                    col("d.experimentId").alias("experiment_id"));

            Column ts = coalesce(
                    col("event_timestamp").cast("timestamp"),
                    to_timestamp(col("event_timestamp"), "yyyy-MM-dd'T'HH:mm:ss"));

            WindowSpec w = Window.partitionBy(col("user_id"), col("experiment_id")).orderBy(ts.asc());

            Dataset<Row> out = projected
                    .withColumn("rn", row_number().over(w))
                    .filter(col("rn").equalTo(lit(1)))
                    .drop("rn")
                    .withColumn("exposure_date", date_format(ts, "yyyy-MM-dd"));

            out.write()
                    .mode(SaveMode.Append)
                    .partitionBy("experiment_id", "exposure_date")
                    .parquet(a.output);
        } finally {
            spark.stop();
        }
    }

    private record Args(String rawInput, String assignmentsCsv, String output, String master, String shufflePartitions) {
        static Args parse(String[] args) {
            String rawInput = null;
            String assignments = null;
            String output = null;
            String master = "local[*]";
            String shufflePartitions = "8";

            for (int i = 0; i < args.length; i++) {
                String k = args[i];
                String v = (i + 1) < args.length ? args[i + 1] : null;
                if ("--rawInput".equals(k)) {
                    rawInput = v;
                    i++;
                } else if ("--assignments".equals(k)) {
                    assignments = v;
                    i++;
                } else if ("--output".equals(k)) {
                    output = v;
                    i++;
                } else if ("--master".equals(k)) {
                    master = v;
                    i++;
                } else if ("--shufflePartitions".equals(k)) {
                    shufflePartitions = v;
                    i++;
                } else if ("--help".equals(k) || "-h".equals(k)) {
                    usageAndExit(0);
                } else {
                    usageAndExit(2);
                }
            }

            if (rawInput == null || assignments == null || output == null) {
                usageAndExit(2);
            }
            return new Args(rawInput, assignments, output, master, shufflePartitions);
        }

        private static void usageAndExit(int code) {
            System.err.println("""
Usage:
  ExposureBatchJob --rawInput <dir> --assignments <csv> --output <dir> [--master <sparkMaster>] [--shufflePartitions <n>]

Examples:
  --rawInput data/raw/user-sessions --assignments data/dim/experiment-assignments/current/assignments.csv --output data/curated/exposure-output
  --master local[*]
""");
            System.exit(code);
        }
    }
}

