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
│   │   └── UserSessionConsumer.java      # Kafka consumer (batch buffering)
│   ├── generator/
│   │   └── UserSessionEventGenerator.java # Simulates app events to Kafka
│   ├── model/
│   │   ├── UserSessionEvent.java         # Kafka event model
│   │   ├── ExperimentAssignment.java     # DB entity
│   │   └── ExperimentAssignmentRepository.java
│   └── service/
│       ├── ExposureDatasetService.java   # Core Spark processing (broadcast join, dedup, parquet)
│       └── DataSeeder.java              # Seeds experiment assignments in H2 DB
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
3. **UserSessionConsumer** buffers events in batches
4. **ExposureDatasetService** runs Spark to:
   - Load session events
   - Broadcast join with experiment assignments
   - Deduplicate (first exposure per user+experiment)
   - Write Parquet files

### Step 3 — Check the Output

Parquet files will be written to `/tmp/exposure-dataset/output/` with this structure:
```
/tmp/exposure-dataset/output/
  └── experimentId=EXP-001/
        └── exposure_date=2026-04-14/
              └── part-00000-....parquet
  └── experimentId=EXP-002/
        └── exposure_date=2026-04-14/
              └── part-00000-....parquet
```

You can read them with Spark:
```java
sparkSession.read().parquet("/tmp/exposure-dataset/output/").show();
```

Or in production, data scientists would query using **Amazon Athena** with SQL.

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
