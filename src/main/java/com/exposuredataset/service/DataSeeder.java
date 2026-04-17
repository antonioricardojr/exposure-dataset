package com.exposuredataset.service;

import com.exposuredataset.model.ExperimentAssignment;
import com.exposuredataset.repository.ExperimentAssignmentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Loads experiment assignments into the in-memory H2 DB on startup — same role as described in the
 * broadcast-join design (small assignment table vs large event stream).
 */
@Slf4j
@Component
@Order(0)
@RequiredArgsConstructor
public class DataSeeder implements ApplicationRunner {

    private final ExperimentAssignmentRepository repository;
    private final ExperimentAssignmentExportService exportService;

    @Value("${server.port}")
    private int serverPort;

    /**
     * Matches {@code user-001} … {@code user-005} used by {@link com.exposuredataset.generator.UserSessionEventGenerator}.
     * Variants name site feature areas (same vocabulary as session {@code featureId}) so assignments line up with a web-app scenario.
     */
    @Override
    @Transactional
    public void run(ApplicationArguments args) {
        List<ExperimentAssignment> rows = List.of(
                ExperimentAssignment.builder()
                        .userId("user-001")
                        .experimentId("EXP-001")
                        .variant("CHECKOUT")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-001")
                        .experimentId("EXP-002")
                        .variant("SEARCH")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-002")
                        .experimentId("EXP-001")
                        .variant("HOMEPAGE")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-002")
                        .experimentId("EXP-002")
                        .variant("PROFILE")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-003")
                        .experimentId("EXP-001")
                        .variant("SEARCH")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-003")
                        .experimentId("EXP-002")
                        .variant("CHECKOUT")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-004")
                        .experimentId("EXP-001")
                        .variant("PROFILE")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-004")
                        .experimentId("EXP-002")
                        .variant("HOMEPAGE")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-005")
                        .experimentId("EXP-001")
                        .variant("CHECKOUT")
                        .build(),
                ExperimentAssignment.builder()
                        .userId("user-005")
                        .experimentId("EXP-002")
                        .variant("PROFILE")
                        .build());

        repository.saveAll(rows);
        exportService.exportCurrentAssignmentsCsv();
        log.info(
                "Seeded {} experiment assignments into H2 (users ↔ experiments/variants). H2 console: http://localhost:{}/h2-console — JDBC URL jdbc:h2:mem:experimentsdb, user sa, password (empty)",
                rows.size(),
                serverPort);
    }
}
