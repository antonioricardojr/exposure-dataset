package com.exposuredataset.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Which experiment arm each user is assigned to (e.g. site feature area: CHECKOUT, HOMEPAGE, SEARCH, PROFILE).
 * Used for broadcast join against session events in the exposure pipeline.
 */
@Entity
@Table(
        name = "experiment_assignments",
        uniqueConstraints = @UniqueConstraint(columnNames = {"user_id", "experiment_id"}))
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ExperimentAssignment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "user_id", nullable = false, length = 64)
    private String userId;

    @Column(name = "experiment_id", nullable = false, length = 64)
    private String experimentId;

    /** Feature-area arm, aligned with session {@code featureId} (e.g. CHECKOUT, HOMEPAGE). */
    @Column(nullable = false, length = 64)
    private String variant;
}
