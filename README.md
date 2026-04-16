# Exposure Dataset Pipeline

A Spring Boot + Apache Spark application that simulates the **Central Exposure Dataset** initiative discussed in the system design interview.

**Troubleshooting & POC lessons learned:** see [docs/poc-lessons-learned.md](docs/poc-lessons-learned.md) (Kafka, Spark + Java 17, ANTLR, IDE classpath, and simplifications for the next build).

## What This Project Demonstrates

This project implements the exact architecture we designed in the mock interview:

```
Kafka (user sessions) → Batch Consumer → Spark Processing → Parquet on S3
                                              ↑
                                    Broadcast Join with
                                    Experiment Assignments DB
```

### Key Concepts Implemented

1. **Kafka Batch Consumption** — events are buffered and processed in batches, not one by one (the performance fix from the bottleneck story)
2. **Broadcast Join** — experiment assignments (small dataset) are broadcast to all Spark workers, avoiding expensive shuffles
3. **Deduplication** — first exposure per user+experiment is kept, duplicates are dropped
4. **Parquet Partitioning** — output is partitioned by `experiment_id` and `date` for efficient querying

---

## Project Structure

```
exposure-dataset/
├── docker/
│   └── docker-compose.yml          # Kafka + Kafka UI
├── src/main/java/com/exposuredataset/
│   ├── ExposureDatasetApplication.java   # Main Spring Boot app
│   ├── config/
│   │   └── SparkConfig.java              # Spark session configuration
│   ├── consumer/
│   │   └── UserSessionBatchConsumer.java # Kafka consumer (batch buffering)
│   ├── generator/
│   │   └── UserSessionEventGenerator.java # Simulates app events to Kafka
│   ├── jobs/
│   │   └── ExposureBatchJob.java         # Standalone Spark batch job (reads raw landing + dim snapshot)
│   ├── model/
│   │   ├── UserSessionEvent.java         # Kafka event model
│   │   ├── ExperimentAssignment.java     # DB entity
│   │   └── ExperimentAssignmentRepository.java
│   ├── service/
│   │   ├── CuratedExposureStreamingJob.java # Spark Structured Streaming curator (raw JSONL → curated Parquet)
│   │   ├── ExposureDatasetService.java   # Legacy embedded Spark writer (disabled by default)
│   │   ├── DataSeeder.java              # Seeds experiment assignments in H2 DB
│   │   ├── RawEventLandingService.java  # Lands raw Kafka batches as JSONL (S3-analog)
│   │   └── ExperimentAssignmentExportService.java # Exports assignment dim snapshot for batch jobs
│   └── s3/
│       └── LocalPartitionedParquetS3Publisher.java # Optional: mirror local Parquet partitions to S3
└── src/main/resources/
    └── application.yml                  # Configuration
```

---

## How to Run

### Step 1 — Start Kafka
```bash
cd docker
docker-compose up -d
```

Wait ~15 seconds for Kafka to be ready. You can verify at http://localhost:8080 (Kafka UI).

### Step 2 — Run the Application
```bash
mvn spring-boot:run
```

### What Happens Automatically

1. **DataSeeder** seeds the H2 DB with experiment assignments
2. **UserSessionEventGenerator** produces 200 user session events to Kafka
3. **UserSessionBatchConsumer** consumes events in batches
4. **RawEventLandingService** writes each consumed batch to a local “raw landing zone” (newline-delimited JSON)
5. **CuratedExposureStreamingJob** runs Spark Structured Streaming to:
   - Read raw JSONL under `data/raw/user-sessions/`
   - Broadcast join with the exported assignments snapshot CSV
   - Deduplicate (first exposure per user+experiment)
   - Append Hive-partitioned Parquet under `data/curated/exposure-output/`
6. (Optional) If `app.s3.publish.enabled=true`, **LocalPartitionedParquetS3Publisher** uploads newly written `*.parquet`
   files from the local output directory to S3 (skips Spark `_temporary/` paths)

> Note: the repo still contains a legacy embedded path (**`ExposureDatasetService` → `data/exposure-output/`**),
> but it is **disabled by default** (`app.exposure.enabled=false` in `application.yml`).

### Step 3 — Check the Output

Curated Parquet files are written to `data/curated/exposure-output/` (under the repo) with this structure:
```
data/curated/exposure-output/
  └── experiment_id=EXP-001/
        └── exposure_date=2026-04-15/
              └── part-....parquet
  └── experiment_id=EXP-002/
        └── exposure_date=2026-04-15/
              └── part-....parquet
```

Raw Kafka batches are also persisted to:
`data/raw/user-sessions/date=YYYY-MM-DD/batch-<timestamp>.jsonl`

And the small “dimension” snapshot used for broadcast joins is exported to:
`data/dim/experiment-assignments/current/assignments.csv`

You can read the Parquet output with Spark:
```java
sparkSession.read().parquet("data/curated/exposure-output/").show();
```

Or in production, data scientists would query using **Amazon Athena** with SQL.

### Optional — Publish curated Parquet to S3 (POC)

This app can mirror locally-written partitioned Parquet to S3 after each Spark micro-batch completes.

Configure in `src/main/resources/application.yml` under `app.s3.*`:

- `app.s3.publish.enabled`: turn publishing on/off
- `app.s3.region`, `app.s3.bucket`: destination
- `app.s3.curated-key-prefix` (and/or `app.s3.exposure-key-prefix` for the legacy writer): S3 key prefixes

Credentials use the **AWS SDK default credential provider chain** (same sources as AWS CLI: env vars, `~/.aws/credentials`, SSO, etc.).

Sanity check in S3:

```bash
aws s3 ls "s3://YOUR_BUCKET/YOUR_PREFIX/" --region YOUR_REGION
```

### Step 4 — View H2 Database
Open http://localhost:8081/h2-console
- JDBC URL: `jdbc:h2:mem:experimentsdb`
- User: `sa`
- Password: (empty)

---

## Architecture Decisions & Trade-offs

| Decision | Why |
|---|---|
| Batch processing | Processing item-by-item causes too many DB queries and slow writes at scale |
| Broadcast join | Experiment assignments are small — sending to all workers avoids network shuffles |
| Deduplication | A user should only be counted once per experiment for accurate A/B test results |
| Parquet format | Columnar format — fast and cheap for analytical queries by data scientists |
| Partition by experiment_id + date | Queries only scan relevant partitions, not the entire dataset |
| Snappy compression | Good balance of compression ratio and read/write speed |

---

## Standalone Spark batch job (EMR-friendly)

To learn EMR-style execution, the repo includes a standalone Spark entrypoint that reads the raw landing zone + exported assignments snapshot and writes curated Parquet.

Build the jar:
```bash
mvn -DskipTests package
```

Run with `spark-submit` (available on EMR; locally you need Spark installed):
```bash
spark-submit --class com.exposuredataset.jobs.ExposureBatchJob target/exposure-dataset-1.0.0.jar \
  --rawInput data/raw/user-sessions \
  --assignments data/dim/experiment-assignments/current/assignments.csv \
  --output data/curated/exposure-output
```

## Interview Talking Points

When asked about this project in an interview:

**"Why broadcast join instead of a regular join?"**
> Because the experiment assignments table is much smaller than the billions of session events. Broadcasting it to every worker means each worker joins locally without shuffling data across the network. Shuffles are the most expensive operation in Spark.

**"How do you handle duplicate events?"**
> We use a window function partitioned by userId + experimentId, ordered by eventTimestamp ascending. We keep only rank=1 — the earliest exposure per user per experiment.

**"How would you scale this to billions of events?"**
> Replace local Spark mode with Amazon EMR. Replace local Parquet output with S3. Add Spark checkpointing for fault tolerance. Add watermarking for late-arriving events. Scale Kafka partitions to increase consumer parallelism.

**"How would data scientists query the output?"**
> Using Amazon Athena — it provides serverless SQL on top of S3 Parquet files. No extra infrastructure needed. The partition structure (experiment_id + date) ensures queries are fast and cost-efficient.
