package com.exposuredataset.config;

import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * Batch Kafka listener with manual commits after Spark + Parquet succeed.
 * Uses Spring Boot's configurer so all Kafka listener auto-config (error handlers, observation, etc.) applies.
 */
@Configuration
public class KafkaConsumerConfig {

    /**
     * Spring Boot's configurer uses {@code Object, Object} generics; the runtime factory is the same instance.
     */
    @Bean
    @SuppressWarnings("unchecked")
    public ConcurrentKafkaListenerContainerFactory<String, String> batchKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<String, String> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(
                factory,
                (ConsumerFactory<Object, Object>) (ConsumerFactory<?, ?>) consumerFactory);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return (ConcurrentKafkaListenerContainerFactory<String, String>)
                (ConcurrentKafkaListenerContainerFactory<?, ?>) factory;
    }
}
