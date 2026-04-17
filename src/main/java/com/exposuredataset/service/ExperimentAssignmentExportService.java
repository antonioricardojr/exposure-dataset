package com.exposuredataset.service;

import com.exposuredataset.model.ExperimentAssignment;
import com.exposuredataset.repository.ExperimentAssignmentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;

/**
 * Exports the small experiment-assignment dimension to a local file so Spark batch jobs
 * (later: EMR) can broadcast-join without needing DB connectivity.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ExperimentAssignmentExportService {

    private final ExperimentAssignmentRepository repository;

    @Value("${app.dim.enabled:true}")
    private boolean enabled;

    @Value("${app.dim.assignments-csv:${user.dir}/data/dim/experiment-assignments/current/assignments.csv}")
    private String assignmentsCsv;

    public void exportCurrentAssignmentsCsv() {
        if (!enabled) {
            return;
        }

        List<ExperimentAssignment> rows = repository.findAll();
        if (rows.isEmpty()) {
            log.warn("Dim export skipped: no experiment assignments found");
            return;
        }

        Path out = Path.of(assignmentsCsv);
        Path dir = out.getParent();
        if (dir == null) {
            throw new IllegalStateException("Invalid assignments CSV path: " + assignmentsCsv);
        }

        try {
            Files.createDirectories(dir);
            Path tmp = dir.resolve(out.getFileName().toString() + ".tmp");
            try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
                w.write("userId,experimentId,variant");
                w.newLine();
                for (ExperimentAssignment a : rows) {
                    w.write(csv(a.getUserId()));
                    w.write(',');
                    w.write(csv(a.getExperimentId()));
                    w.write(',');
                    w.write(csv(a.getVariant()));
                    w.newLine();
                }
            }
            Files.move(tmp, out, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            log.info("Dim export: wrote {} experiment assignments to {}", rows.size(), out);
        } catch (IOException e) {
            throw new RuntimeException("Failed exporting assignments CSV to " + out, e);
        }
    }

    private static String csv(String s) {
        if (s == null) return "";
        boolean needsQuote = s.indexOf(',') >= 0 || s.indexOf('"') >= 0 || s.indexOf('\n') >= 0 || s.indexOf('\r') >= 0;
        if (!needsQuote) return s;
        return '"' + s.replace("\"", "\"\"") + '"';
    }
}

