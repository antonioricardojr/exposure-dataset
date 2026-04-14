package com.exposuredataset.config;

import jakarta.annotation.PreDestroy;
import org.apache.spark.sql.SparkSession;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Local Spark session for broadcast join + Parquet writes (same JVM as Spring Boot).
 */
@Configuration
public class SparkConfig {

    private SparkSession sparkSession;

    @Bean
    public SparkSession sparkSession() {
        // JDK module opens must be on the Spring Boot process (see pom spring-boot.run.jvmArguments or IDE launch vmArgs).
        sparkSession = SparkSession.builder()
                .appName("exposure-dataset")
                .master("local[*]")
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.ui.enabled", "false")
                .getOrCreate();
        return sparkSession;
    }

    @PreDestroy
    public void stopSpark() {
        if (sparkSession != null) {
            sparkSession.stop();
            sparkSession = null;
        }
    }
}
