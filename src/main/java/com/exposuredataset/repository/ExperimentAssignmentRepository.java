package com.exposuredataset.repository;

import com.exposuredataset.model.ExperimentAssignment;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ExperimentAssignmentRepository extends JpaRepository<ExperimentAssignment, Long> {

    List<ExperimentAssignment> findByUserId(String userId);

    List<ExperimentAssignment> findByExperimentId(String experimentId);
}
