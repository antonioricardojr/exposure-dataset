package com.exposuredataset.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * Persists raw Kafka payloads to disk in newline-delimited JSON (an S3-like landing zone).
 * This is intentionally simple so the same Spark job can later read from s3://... with minimal changes.
 */
@Service
@Slf4j
public class RawEventLandingService {

    private static final DateTimeFormatter DATE = DateTimeFormatter.ISO_LOCAL_DATE;

    @Value("${app.raw.enabled:true}")
    private boolean enabled;

    @Value("${app.raw.output-dir:${user.dir}/data/raw}")
    private String outputDir;

    public void land(String datasetName, List<String> jsonLines) {
        if (!enabled || jsonLines == null || jsonLines.isEmpty()) {
            return;
        }

        Path baseDir = Path.of(outputDir);
        Path dayDir = baseDir.resolve(datasetName).resolve("date=" + LocalDate.now().format(DATE));
        try {
            Files.createDirectories(dayDir);
            String fileBase = "batch-" + System.currentTimeMillis();
            Path tmp = dayDir.resolve(fileBase + ".jsonl.tmp");
            Path out = dayDir.resolve(fileBase + ".jsonl");

            try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
                for (String line : jsonLines) {
                    w.write(line);
                    w.newLine();
                }
            }
            Files.move(tmp, out, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

            log.info("Raw landing: wrote {} events to {}", jsonLines.size(), out);
        } catch (IOException e) {
            throw new RuntimeException("Failed to land raw events under " + dayDir, e);
        }
    }
}

