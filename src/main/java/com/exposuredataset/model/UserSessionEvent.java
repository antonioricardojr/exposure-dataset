package com.exposuredataset.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * Represents a user session event coming from Kafka.
 * This is the raw event fired by the application when a user
 * interacts with a feature that is part of an experiment.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserSessionEvent {

    private String eventId;
    private String userId;
    private String sessionId;
    private String featureId;
    private String action; // e.g. "PAGE_VIEW", "CLICK", "PURCHASE"

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime eventTimestamp;
}
