# POC struggle map and next-time simplifications

This document captures problems we hit while building this Spring Boot + Kafka + Spark + JPA POC, how we fixed them, and how to reduce pain on the next similar project. It focuses on Java/Spring friction and serialization/classpath version conflicts.

---

## 1. Spring Boot lifecycle vs “app keeps running”

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| No web server | `CommandLineRunner` finished and JVM exited; debug session ended instantly | Added `spring-boot-starter-web` + `server.port`; replaced one-shot runner with `@Scheduled` producer | Decide upfront: **batch CLI** (exit 0) vs **long-running service** (need Web or `SpringApplication.setRegisterShutdownHook` + blocking thread). Don’t mix “demo” expectations without picking one. |

---

## 2. Kafka producer: async vs “did it really land?”

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| Fire-and-forget sends | Logs said "Sent" but broker hadn’t acked; failures silent | `kafkaTemplate.send(...).get(timeout)` + `flush()`; log partition/offset | Document **sync vs async** in the README; default to **sync** for POCs or use callbacks with error logging. |

---

## 3. Docker Kafka + Kafka UI (network topology)

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| Single `ADVERTISED_LISTENERS=localhost:9092` | Host producer OK; **Kafka UI inside Docker** got bad metadata → empty UI | Dual listeners: internal `kafka:29092`, host `localhost:9092`; UI bootstrap `kafka:29092` | Copy a **known-good compose** for dev (Confluent/Bitnami) with **internal + external** listeners from day one; document “host apps use `:9092`”. |

---

## 4. H2 console / in-memory DB

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| Default JDBC URL in console | Error about `~/test` or wrong path | Use **`jdbc:h2:mem:experimentsdb`**, `sa`, empty password—must match `spring.datasource.url` | Put **exact console steps** in README or keep them centralized here + README link. |

---

## 5. Embedded Spark on Java 17 (often “invisible” Spring + Spark pain)

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| JPMS / unsafe / NIO | `DirectBuffer` / `sun.nio.ch` / `StorageUtils` failures | **`--add-opens`** on the **Spring Boot process** (see [`pom.xml`](../pom.xml) `spring-boot.run.jvmArguments`, [`.vscode/launch.json`](../.vscode/launch.json) `vmArgs`) | Do **not** rely on `spark.driver.extraJavaOptions` alone for a process that *is* the Spring JVM. Add the same opens to **Maven exec** / CI. |
| Spring Boot 3 vs Spark | `javax.servlet.http.HttpServlet` not found | Explicit **`javax.servlet-api`** (Spark stack still expects `javax` for some code paths) | Track “**Jakarta in Boot 3, javax in Spark**” as a known integration checkbox. |

```mermaid
flowchart LR
  subgraph jvm [Single JVM Spring plus Spark]
    SB[Spring Boot Tomcat Jakarta]
    SP[Spark local]
  end
  SB --> jvm
  SP --> jvm
  jvm --> opens["Needs JPMS opens"]
  SP --> javax["May need javax.servlet jar"]
```

---

## 6. Serialization / classpath version wars (ANTLR + JSON stack)

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| **ANTLR** | `ATN; Could not deserialize ATN with version 3 (expected 4)` — **Hibernate** pulls `antlr4-runtime` **4.10.x**, **Spark Catalyst** parsers need a compatible runtime | Pin **`org.antlr:antlr4-runtime`** (e.g. **4.9.3**) via `dependencyManagement` + direct dependency in [`pom.xml`](../pom.xml) | **Option A:** force one `antlr4-runtime` early. **Option B (cleaner architecture):** don’t put **Hibernate** and **Spark SQL** on the same fat classpath—e.g. export assignments to Parquet/CSV, or run Spark in a **separate process** / container / job server. |
| Jackson / multiple SLF4J | Warnings about multiple SLF4J providers / Spark vs Logback | Mostly warnings; ensure **one** logging facade wins in production | Use **`mvn dependency:tree \| grep -E 'antlr|jackson|log4j|slf4j'`** in CI as a smoke check. |

---

## 7. Spring Kafka: batch listener + Boot 3 generics

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| `ConcurrentKafkaListenerContainerFactoryConfigurer` signature | Compile error: `String,String` vs `Object,Object` factory | Use `Object,Object` factory + **narrowing casts** + `@SuppressWarnings` in [`KafkaConsumerConfig.java`](../src/main/java/com/exposuredataset/config/KafkaConsumerConfig.java) | Copy a **minimal batch + manual ack** template from Spring docs / Boot 3 sample; don’t hand-roll factory without `configure()`. |
| Consumer “does nothing” / no breakpoints | Listener on another thread; or not compiled; wrong Run vs Debug | **@KafkaListener** `id`, INFO logs, `ConcurrentKafkaListenerContainerFactoryConfigurer`; **Debug (F5)** with vmArgs; [`.vscode/tasks.json`](../.vscode/tasks.json) **preLaunchTask** `mvn compile`; `shortenCommandLine: none` if argfile breaks classpath | Pin **JDK 17** in [`.vscode/settings.json`](../.vscode/settings.json); always **compile before debug**; document “breakpoints on `kafka-*` threads”. |

---

## 8. IDE / classpath: `ClassNotFoundException` main class

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| Stale or broken launch | `ExposureDatasetApplication` not found | `mvn compile`; pre-launch compile; `shortenCommandLine: none` | Same as above—**reproducible launch** in repo. |

---

## 9. Python / Parquet viewing

| Issue | Symptom | Fix | Simplify next time |
|--------|---------|-----|---------------------|
| Ad-hoc inspection | Hard to eyeball Parquet | [`scripts/load_parquet.py`](../scripts/load_parquet.py), [`notebooks/explore_parquet.ipynb`](../notebooks/explore_parquet.ipynb), [`scripts/requirements.txt`](../scripts/requirements.txt) | Keep **one** story: “run notebook from repo root or `notebooks/`” (path logic already in the notebook). |

---

## Biggest simplifications for “next similar app”

1. **Split Spark from Spring (strongest reduction of Java/Spring annoyance)**  
   - Spring: Kafka ingest, REST, H2/JPA, write **JSON lines or Parquet staging** to disk/S3.  
   - Spark: **batch job** (Spark submit, EMR, Databricks) reads staging + assignment table export.  
   - Eliminates: JPMS + javax + ANTLR + Log4j overlap in **one** JVM.

2. **If Spark must stay embedded**  
   - Lock **JDK 17** everywhere (IDE, Maven, CI).  
   - Checklist: `javax.servlet-api`, full `--add-opens` list, pinned **`antlr4-runtime`**, `dependency:tree` gate in CI.

3. **Kafka**  
   - Dual-listener compose template from the start.  
   - Producer: explicit sync or documented async + metrics.

4. **Docs**  
   - One-page “developer setup”: JDK, Docker Kafka URLs, H2 JDBC string, Parquet path (`data/exposure-output`), Jupyter commands.

---

## See also

- [README.md](../README.md) — run instructions and architecture overview.
