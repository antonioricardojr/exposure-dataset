package com.exposuredataset.consumer;

import com.exposuredataset.service.RawEventLandingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Consumes user-session JSON from Kafka in batches and writes each batch to the raw landing zone.
 * A separate Spark job (standalone or streaming) is responsible for generating curated Parquet.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class UserSessionBatchConsumer {

    private final RawEventLandingService rawEventLandingService;

    @KafkaListener(
            id = "user-sessions-batch",
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "batchKafkaListenerContainerFactory")
    public void onSessionBatch(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        log.info(
                "[{}] Kafka consumer invoked, batch size={}",
                Thread.currentThread().getName(),
                records == null ? 0 : records.size());
        if (records == null || records.isEmpty()) {
            acknowledgment.acknowledge();
            return;
        }
        List<String> payloads =
                records.stream().map(ConsumerRecord::value).collect(Collectors.toList());
        try {
            rawEventLandingService.land("user-sessions", payloads);
            acknowledgment.acknowledge();
        } catch (RuntimeException e) {
            log.error("Failed processing batch of {} Kafka records; offsets not committed", records.size(), e);
            throw e;
        }
    }
}
