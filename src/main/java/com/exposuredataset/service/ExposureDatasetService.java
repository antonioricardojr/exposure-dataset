package com.exposuredataset.service;

import com.exposuredataset.s3.LocalPartitionedParquetS3Publisher;
import com.exposuredataset.model.ExperimentAssignment;
import com.exposuredataset.repository.ExperimentAssignmentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.to_timestamp;

/**
 * Loads session events from a Kafka batch, broadcast-joins to experiment assignments, deduplicates
 * (first exposure per user+experiment in the batch), appends Parquet partitioned by experiment + date.
 */
@RequiredArgsConstructor
@Service
@Slf4j
@ConditionalOnProperty(name = "app.exposure.enabled", havingValue = "true", matchIfMissing = false)
public class ExposureDatasetService {

    private final SparkSession sparkSession;
    private final ExperimentAssignmentRepository experimentAssignmentRepository;
    private final LocalPartitionedParquetS3Publisher s3Publisher;

    @Value("${app.exposure.output-dir}")
    private String outputDir;

    @Value("${app.s3.exposure-key-prefix:${app.s3.key-prefix:}}")
    private String exposureS3KeyPrefix;

    public void processSessionJsonBatch(List<String> jsonLines) {
        if (jsonLines == null || jsonLines.isEmpty()) {
            return;
        }

        List<ExperimentAssignment> assignments = experimentAssignmentRepository.findAll();
        if (assignments.isEmpty()) {
            log.warn("No experiment assignments loaded; skipping batch of {} events", jsonLines.size());
            return;
        }

        Dataset<String> jsonDs = sparkSession.createDataset(jsonLines, Encoders.STRING());
        Dataset<Row> sessions = sparkSession.read().json(jsonDs);

        List<Row> assignRows = new ArrayList<>();
        for (ExperimentAssignment a : assignments) {
            assignRows.add(RowFactory.create(a.getUserId(), a.getExperimentId(), a.getVariant()));
        }
        StructType assignSchema =
                new StructType()
                        .add("userId", DataTypes.StringType, false)
                        .add("experimentId", DataTypes.StringType, false)
                        .add("variant", DataTypes.StringType, false);
        Dataset<Row> assignDf = sparkSession.createDataFrame(assignRows, assignSchema).hint("broadcast");

        Dataset<Row> s = sessions.alias("s");
        Dataset<Row> a = assignDf.alias("a");

        Column joinCond =
                col("s.userId").equalTo(col("a.userId")).and(col("s.featureId").equalTo(col("a.variant")));

        Dataset<Row> joined = s.join(a, joinCond, "inner");

        Dataset<Row> projected =
                joined.select(
                        col("s.eventId").alias("event_id"),
                        col("s.userId").alias("user_id"),
                        col("s.sessionId").alias("session_id"),
                        col("s.featureId").alias("feature_id"),
                        col("s.action").alias("action"),
                        col("s.eventTimestamp").alias("event_timestamp"),
                        col("a.experimentId").alias("experiment_id"));

        Column ts =
                coalesce(
                        col("event_timestamp").cast("timestamp"),
                        to_timestamp(col("event_timestamp"), "yyyy-MM-dd'T'HH:mm:ss"));

        WindowSpec w =
                Window.partitionBy(col("user_id"), col("experiment_id"))
                        .orderBy(ts.asc());

        Dataset<Row> deduped =
                projected.withColumn("rn", row_number().over(w))
                        .filter(col("rn").equalTo(lit(1)))
                        .drop("rn");

        Dataset<Row> out =
                deduped.withColumn("exposure_date", date_format(ts, "yyyy-MM-dd"));

        long rowCount = out.count();
        out.write()
                .mode(SaveMode.Append)
                .partitionBy("experiment_id", "exposure_date")
                .parquet(outputDir);

        s3Publisher.publishDirectory(Path.of(outputDir), exposureS3KeyPrefix);

        log.info(
                "Parquet append: {} Kafka messages in → {} rows after join+dedup (under {})",
                jsonLines.size(),
                rowCount,
                outputDir);
    }
}
