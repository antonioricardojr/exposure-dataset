package com.exposuredataset.generator;

import com.exposuredataset.model.UserSessionEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
public class UserSessionEventGenerator {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Random random = new Random();
    private final AtomicInteger batchNumber = new AtomicInteger(0);

    @Value("${app.kafka.topic}")
    private String topic;

    @Value("${app.kafka.batch-size}")
    private int batchSize;

    @Value("${app.kafka.publish-interval-ms}")
    private long publishIntervalMs;

    private static final List<String> USER_IDS =
            List.of("user-001", "user-002", "user-003", "user-004", "user-005");

    private static final List<String> FEATURES =
            List.of("CHECKOUT", "HOMEPAGE", "SEARCH", "PROFILE");

    private static final List<String> ACTIONS =
            List.of("PAGE_VIEW", "CLICK", "SCROLL", "PURCHASE");

    @Autowired
    public UserSessionEventGenerator(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    /**
     * Sends {@link #batchSize} events, then waits {@code app.kafka.publish-interval-ms} before the next batch.
     */
    @Scheduled(initialDelayString = "${app.kafka.initial-delay-ms}", fixedDelayString = "${app.kafka.publish-interval-ms}")
    public void publishBatch() throws Exception {
        int batch = batchNumber.incrementAndGet();
        log.info("Batch {} — producing {} user session events to topic '{}'...", batch, batchSize, topic);

        for (int i = 0; i < batchSize; i++) {
            UserSessionEvent event = UserSessionEvent.builder()
                    .eventId(UUID.randomUUID().toString())
                    .userId(USER_IDS.get(random.nextInt(USER_IDS.size())))
                    .sessionId("session-" + UUID.randomUUID().toString().substring(0, 8))
                    .featureId(FEATURES.get(random.nextInt(FEATURES.size())))
                    .action(ACTIONS.get(random.nextInt(ACTIONS.size())))
                    .eventTimestamp(LocalDateTime.now())
                    .build();

            String json = objectMapper.writeValueAsString(event);
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, event.getUserId(), json);
            SendResult<String, String> result =
                    kafkaTemplate.send(record).get(30, TimeUnit.SECONDS);
            var meta = result.getRecordMetadata();
            log.info(
                    "Acked: batch={}, topic={}, partition={}, offset={}, userId={}, feature={}, action={}",
                    batch,
                    meta.topic(),
                    meta.partition(),
                    meta.offset(),
                    event.getUserId(),
                    event.getFeatureId(),
                    event.getAction());
        }

        kafkaTemplate.flush();
        log.info("Batch {} complete (all records acked). Next batch in {} ms. Kafka UI: http://localhost:8080",
                batch,
                publishIntervalMs);
    }
}
