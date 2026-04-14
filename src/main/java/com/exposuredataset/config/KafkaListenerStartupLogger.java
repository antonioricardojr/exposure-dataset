package com.exposuredataset.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Logs registered Kafka listener containers after startup (helps verify the consumer is actually live).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaListenerStartupLogger implements ApplicationListener<ApplicationReadyEvent> {

    private final KafkaListenerEndpointRegistry registry;

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        int n = registry.getListenerContainerIds().size();
        if (n == 0) {
            log.warn("No @KafkaListener containers registered — consumption is disabled.");
            return;
        }
        for (String id : registry.getListenerContainerIds()) {
            MessageListenerContainer c = registry.getListenerContainer(id);
            log.info(
                    "Kafka listener ready: id={} running={} (set breakpoints here use this JVM thread; use Debug F5 not Run)",
                    id,
                    c != null && c.isRunning());
        }
    }
}
