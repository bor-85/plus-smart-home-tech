package ru.yandex.practicum.collector.mapper;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.SensorEvent;
import ru.yandex.practicum.kafka.telemetry.event.*;
import ru.yandex.practicum.collector.model.ClimateSensorEvent;
import ru.yandex.practicum.collector.model.LightSensorEvent;
import ru.yandex.practicum.collector.model.MotionSensorEvent;
import ru.yandex.practicum.collector.model.SwitchSensorEvent;
import ru.yandex.practicum.collector.model.TemperatureSensorEvent;
import ru.yandex.practicum.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.ScenarioRemovedEvent;


import java.math.BigDecimal;
import java.util.List;

@Component
public class AvroEventMapper {

    public GenericRecord toSensorEventAvro(SensorEvent event) {
        long timestamp = event.getTimestamp().toEpochMilli();
        GenericRecord payload;

        if (event instanceof ClimateSensorEvent e) {
            payload = makeRecord(
                    ClimateSensorAvro.getClassSchema(),
                    "temperature_c", e.getTemperatureC(),
                    "humidity", e.getHumidity(),
                    "co2_level", e.getCo2Level()
            );
        } else if (event instanceof LightSensorEvent e) {
            payload = makeRecord(
                    LightSensorAvro.getClassSchema(),
                    "link_quality", intOrZero(e.getLinkQuality()),
                    "luminosity", intOrZero(e.getLuminosity())
            );
        } else if (event instanceof MotionSensorEvent e) {
            payload = makeRecord(
                    MotionSensorAvro.getClassSchema(),
                    "link_quality", e.getLinkQuality(),
                    "motion", e.getMotion(),
                    "voltage", e.getVoltage()
            );
        } else if (event instanceof SwitchSensorEvent e) {
            payload = makeRecord(
                    SwitchSensorAvro.getClassSchema(),
                    "state", e.getState()
            );
        } else if (event instanceof TemperatureSensorEvent e) {
            payload = makeRecord(
                    TemperatureSensorAvro.getClassSchema(),
                    "id", e.getId(),
                    "hubId", e.getHubId(),
                    "timestamp", timestamp,
                    "temperature_c", e.getTemperatureC(),
                    "temperature_f", e.getTemperatureF()
            );
        } else {
            throw new IllegalArgumentException(
                    "Unsupported sensor event: " + event.getClass()
            );
        }

        return makeRecord(
                SensorEventAvro.getClassSchema(),
                "id", event.getId(),
                "hubId", event.getHubId(),
                "timestamp", timestamp,
                "payload", payload
        );
    }

    public GenericRecord toHubEventAvro(HubEvent event) {
        GenericRecord payload;

        if (event instanceof DeviceAddedEvent e) {
            Schema schema = DeviceAddedEventAvro.getClassSchema();
            payload = makeRecord(
                    schema,
                    "id", e.getId(),
                    "type", enumSymbol(schema, "type", e.getDeviceType())
            );
        } else if (event instanceof DeviceRemovedEvent e) {
            payload = makeRecord(
                    DeviceRemovedEventAvro.getClassSchema(),
                    "id", e.getId()
            );
        } else if (event instanceof ScenarioAddedEvent e) {
            List<GenericRecord> conditions = e.getConditions().stream()
                    .map(this::toScenarioConditionAvro)
                    .toList();

            List<GenericRecord> actions = e.getActions().stream()
                    .map(this::toDeviceActionAvro)
                    .toList();

            payload = makeRecord(
                    ScenarioAddedEventAvro.getClassSchema(),
                    "name", e.getName(),
                    "conditions", conditions,
                    "actions", actions
            );
        } else if (event instanceof ScenarioRemovedEvent e) {
            payload = makeRecord(
                    ScenarioRemovedEventAvro.getClassSchema(),
                    "name", e.getName()
            );
        } else {
            throw new IllegalArgumentException(
                    "Unsupported hub event: " + event.getClass()
            );
        }

        return makeRecord(
                HubEventAvro.getClassSchema(),
                "hub_id", event.getHubId(),
                "timestamp", event.getTimestamp().toEpochMilli(),
                "payload", payload
        );
    }

    private GenericRecord toScenarioConditionAvro(HubEvent.ScenarioCondition condition) {
        Schema schema = ScenarioConditionAvro.getClassSchema();

        return makeRecord(
                schema,
                "sensor_id", condition.getSensorId(),
                "type", enumSymbol(schema, "type", condition.getType()),
                "operation", enumSymbol(schema, "operation", condition.getOperation()),
                "value", normalizeConditionValue(condition.getValue())
        );
    }

    private GenericRecord toDeviceActionAvro(HubEvent.DeviceAction action) {
        Schema schema = DeviceActionAvro.getClassSchema();

        return makeRecord(
                schema,
                "sensor_id", action.getSensorId(),
                "type", enumSymbol(schema, "type", action.getType()),
                "value", action.getValue()
        );
    }

    private GenericData.EnumSymbol enumSymbol(Schema recordSchema, String fieldName, Enum<?> value) {
        return new GenericData.EnumSymbol(
                recordSchema.getField(fieldName).schema(),
                value.name()
        );
    }

    private Object normalizeConditionValue(Object value) {
        if (value == null || value instanceof Boolean) {
            return value;
        }

        if (value instanceof Number number) {
            try {
                return new BigDecimal(number.toString()).intValueExact();
            } catch (NumberFormatException | ArithmeticException e) {
                throw new IllegalArgumentException(
                        "Scenario condition value must be an int32, boolean or null",
                        e
                );
            }
        }

        throw new IllegalArgumentException(
                "Scenario condition value must be an int32, boolean or null"
        );
    }

    private int intOrZero(Integer value) {
        return value == null ? 0 : value;
    }

    private GenericRecord makeRecord(Schema schema, Object... fieldsAndValues) {
        if (fieldsAndValues.length % 2 != 0) {
            throw new IllegalArgumentException("Avro record fields must be supplied in pairs");
        }

        GenericData.Record record = new GenericData.Record(schema);

        for (int i = 0; i < fieldsAndValues.length; i += 2) {
            record.put((String) fieldsAndValues[i], fieldsAndValues[i + 1]);
        }

        return record;
    }
}