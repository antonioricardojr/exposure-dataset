package com.exposuredataset.service;

import com.exposuredataset.s3.LocalPartitionedParquetS3Publisher;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.to_timestamp;

/**
 * Long-running Spark Structured Streaming job that continuously curates raw user-session JSONL files
 * into partitioned Parquet output.
 *
 * This runs in the same JVM as Spring Boot for local learning; on EMR the same logic would run as a
 * standalone Spark application.
 */
@Component
@Slf4j
public class CuratedExposureStreamingJob implements ApplicationListener<ApplicationReadyEvent> {

    private final SparkSession spark;
    private final LocalPartitionedParquetS3Publisher s3Publisher;

    private StreamingQuery query;

    @Value("${app.streaming.enabled:true}")
    private boolean enabled;

    @Value("${app.raw.output-dir:${user.dir}/data/raw}")
    private String rawRoot;

    @Value("${app.dim.assignments-csv:${user.dir}/data/dim/experiment-assignments/current/assignments.csv}")
    private String assignmentsCsv;

    @Value("${app.curated.output-dir:${user.dir}/data/curated/exposure-output}")
    private String curatedOutputDir;

    @Value("${app.s3.curated-key-prefix:${app.s3.key-prefix:}}")
    private String curatedS3KeyPrefix;

    @Value("${app.streaming.checkpoint-dir:${user.dir}/data/checkpoints/curated-exposure}")
    private String checkpointDir;

    @Value("${app.streaming.trigger-seconds:5}")
    private int triggerSeconds;

    public CuratedExposureStreamingJob(SparkSession spark, LocalPartitionedParquetS3Publisher s3Publisher) {
        this.spark = spark;
        this.s3Publisher = s3Publisher;
    }

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        if (!enabled) {
            log.info("CuratedExposureStreamingJob disabled (app.streaming.enabled=false)");
            return;
        }
        if (query != null && query.isActive()) {
            return;
        }

        // Raw landing pattern: <rawRoot>/user-sessions/date=YYYY-MM-DD/*.jsonl
        String rawInput = rawRoot + "/user-sessions";
        try {
            Files.createDirectories(Path.of(rawInput));
        } catch (IOException e) {
            throw new RuntimeException("Failed creating raw input directory: " + rawInput, e);
        }

        // Schema is required for file streaming sources.
        StructType sessionSchema = new StructType()
                .add("eventId", DataTypes.StringType, true)
                .add("userId", DataTypes.StringType, true)
                .add("sessionId", DataTypes.StringType, true)
                .add("featureId", DataTypes.StringType, true)
                .add("action", DataTypes.StringType, true)
                .add("eventTimestamp", DataTypes.StringType, true);

        Dataset<Row> sessionsStream = spark.readStream()
                .schema(sessionSchema)
                .option("recursiveFileLookup", "true")
                .json(rawInput);

        log.info(
                "Starting Spark streaming curator. rawInput={}, assignmentsCsv={}, curatedOutputDir={}, checkpointDir={}, trigger={}s",
                rawInput,
                assignmentsCsv,
                curatedOutputDir,
                checkpointDir,
                triggerSeconds);

        try {
            query = sessionsStream.writeStream()
                    .option("checkpointLocation", checkpointDir)
                    .trigger(Trigger.ProcessingTime(triggerSeconds + " seconds"))
                    .foreachBatch((batchDf, batchId) -> {
                        if (batchDf.isEmpty()) {
                            return;
                        }

                        Dataset<Row> assignments = spark.read()
                                .option("header", "true")
                                .csv(assignmentsCsv)
                                .select(
                                        col("userId").alias("userId"),
                                        col("experimentId").alias("experimentId"),
                                        col("variant").alias("variant"))
                                .hint("broadcast");

                        Dataset<Row> s = batchDf.alias("s");
                        Dataset<Row> d = assignments.alias("d");

                        Column joinCond = col("s.userId").equalTo(col("d.userId"))
                                .and(col("s.featureId").equalTo(col("d.variant")));

                        Dataset<Row> projected = s.join(d, joinCond, "inner")
                                .select(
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
                                .mode("append")
                                .partitionBy("experiment_id", "exposure_date")
                                .parquet(curatedOutputDir);

                        log.info("Curated batch {} wrote to {} (rows={})", batchId, curatedOutputDir, out.count());

                        s3Publisher.publishDirectory(Path.of(curatedOutputDir), curatedS3KeyPrefix);
                    })
                    .start();
        } catch (TimeoutException e) {
            throw new RuntimeException("Timed out starting Spark streaming query", e);
        }
    }

    @PreDestroy
    public void stop() {
        if (query != null) {
            try {
                query.stop();
            } catch (Exception ignored) {
                // best-effort stop
            }
            query = null;
        }
    }
}

