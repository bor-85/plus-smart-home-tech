package ru.yandex.practicum.collector.config;

import org.apache.kafka.clients.producer.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class KafkaProducerLifecycle implements DisposableBean {

    private static final Logger log =
            LoggerFactory.getLogger(KafkaProducerLifecycle.class);

    private final Producer<String, byte[]> producer;

    public KafkaProducerLifecycle(Producer<String, byte[]> producer) {
        this.producer = producer;
    }

    @Override
    public void destroy() {
        try {
            producer.flush();
            log.info("Kafka producer flushed");
        } catch (RuntimeException e) {
            log.warn("Failed to flush Kafka producer during shutdown", e);
        } finally {
            try {
                producer.close(Duration.ofSeconds(5));
                log.info("Kafka producer closed");
            } catch (RuntimeException e) {
                log.warn("Failed to close Kafka producer cleanly", e);
            }
        }
    }
}