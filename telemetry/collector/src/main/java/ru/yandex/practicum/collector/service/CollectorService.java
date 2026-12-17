package ru.yandex.practicum.collector.service;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.collector.mapper.AvroEventMapper;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.SensorEvent;
import ru.yandex.practicum.collector.serialization.AvroBinaryEncoder;

import java.time.Instant;
import java.util.Objects;

@Service
public class CollectorService {

    private static final Logger log = LoggerFactory.getLogger(CollectorService.class);

    private static final String SENSOR_TOPIC = "telemetry.sensors.v1";
    private static final String HUB_TOPIC = "telemetry.hubs.v1";

    private final Producer<String, byte[]> kafkaProducer;
    private final AvroEventMapper mapper;
    private final AvroBinaryEncoder encoder;

    public CollectorService(
            Producer<String, byte[]> kafkaProducer,
            AvroEventMapper mapper,
            AvroBinaryEncoder encoder
    ) {
        this.kafkaProducer = kafkaProducer;
        this.mapper = mapper;
        this.encoder = encoder;
    }

    public void collectSensorEvent(SensorEvent event) {
        SpecificRecordBase avroEvent = mapper.toSensorEventAvro(event);
        send(SENSOR_TOPIC, event.getHubId(), event.getTimestamp(), avroEvent);
    }

    public void collectHubEvent(HubEvent event) {
        SpecificRecordBase avroEvent = mapper.toHubEventAvro(event);
        send(HUB_TOPIC, event.getHubId(), event.getTimestamp(), avroEvent);
    }

    private void send(
            String topic,
            String key,
            Instant eventTimestamp,
            SpecificRecordBase event
    ) {
        byte[] value = encoder.encode(event);
        long timestampMillis = Objects.requireNonNull(
                eventTimestamp,
                "Event timestamp must not be null"
        ).toEpochMilli();

        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(topic, null, timestampMillis, key, value);

        kafkaProducer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send event to Kafka topic {}", topic, exception);
            } else {
                log.debug(
                        "Sent event to topic {}, partition {}, offset {}",
                        topic,
                        metadata.partition(),
                        metadata.offset()
                );
            }
        });
    }
}