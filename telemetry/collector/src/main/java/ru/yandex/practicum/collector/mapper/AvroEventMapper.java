package ru.yandex.practicum.collector.mapper;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.ClimateSensorEvent;
import ru.yandex.practicum.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.LightSensorEvent;
import ru.yandex.practicum.collector.model.MotionSensorEvent;
import ru.yandex.practicum.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.collector.model.ScenarioRemovedEvent;
import ru.yandex.practicum.collector.model.SensorEvent;
import ru.yandex.practicum.collector.model.SwitchSensorEvent;
import ru.yandex.practicum.collector.model.TemperatureSensorEvent;
import ru.yandex.practicum.collector.model.HubEvent.DeviceAction;
import ru.yandex.practicum.collector.model.HubEvent.ScenarioCondition;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.math.BigDecimal;
import java.util.List;

@Component
public class AvroEventMapper {

    public GenericRecord toSensorEventAvro(SensorEvent event) {
        long timestamp = event.getTimestamp().toEpochMilli();

        return makeRecord(
                SensorEventAvro.getClassSchema(),
                "id", event.getId(),
                "hubId", event.getHubId(),
                "timestamp", timestamp,
                "payload", toSensorPayload(event)
        );
    }

    public GenericRecord toHubEventAvro(HubEvent event) {
        return makeRecord(
                HubEventAvro.getClassSchema(),
                "hub_id", event.getHubId(),
                "timestamp", event.getTimestamp().toEpochMilli(),
                "payload", toHubPayload(event)
        );
    }

    private GenericRecord toSensorPayload(SensorEvent event) {
        if (event instanceof ClimateSensorEvent e) {
            return toClimateSensorAvro(e);
        } else if (event instanceof LightSensorEvent e) {
            return toLightSensorAvro(e);
        } else if (event instanceof MotionSensorEvent e) {
            return toMotionSensorAvro(e);
        } else if (event instanceof SwitchSensorEvent e) {
            return toSwitchSensorAvro(e);
        } else if (event instanceof TemperatureSensorEvent e) {
            return toTemperatureSensorAvro(e);
        }

        throw new IllegalArgumentException(
                "Unsupported sensor event: " + event.getClass()
        );
    }

    private GenericRecord toClimateSensorAvro(ClimateSensorEvent event) {
        return makeRecord(
                ClimateSensorAvro.getClassSchema(),
                "temperature_c", event.getTemperatureC(),
                "humidity", event.getHumidity(),
                "co2_level", event.getCo2Level()
        );
    }

    private GenericRecord toLightSensorAvro(LightSensorEvent event) {
        return makeRecord(
                LightSensorAvro.getClassSchema(),
                "link_quality", event.getLinkQuality(),
                "luminosity", event.getLuminosity()
        );
    }

    private GenericRecord toMotionSensorAvro(MotionSensorEvent event) {
        return makeRecord(
                MotionSensorAvro.getClassSchema(),
                "link_quality", event.getLinkQuality(),
                "motion", event.getMotion(),
                "voltage", event.getVoltage()
        );
    }

    private GenericRecord toSwitchSensorAvro(SwitchSensorEvent event) {
        return makeRecord(
                SwitchSensorAvro.getClassSchema(),
                "state", event.getState()
        );
    }

    private GenericRecord toTemperatureSensorAvro(TemperatureSensorEvent event) {
        return makeRecord(
                TemperatureSensorAvro.getClassSchema(),
                "temperature_c", event.getTemperatureC(),
                "temperature_f", event.getTemperatureF()
        );
    }

    private GenericRecord toHubPayload(HubEvent event) {
        if (event instanceof DeviceAddedEvent e) {
            return toDeviceAddedAvro(e);
        } else if (event instanceof DeviceRemovedEvent e) {
            return toDeviceRemovedAvro(e);
        } else if (event instanceof ScenarioAddedEvent e) {
            return toScenarioAddedAvro(e);
        } else if (event instanceof ScenarioRemovedEvent e) {
            return toScenarioRemovedAvro(e);
        }

        throw new IllegalArgumentException(
                "Unsupported hub event: " + event.getClass()
        );
    }

    private GenericRecord toDeviceAddedAvro(DeviceAddedEvent event) {
        Schema schema = DeviceAddedEventAvro.getClassSchema();

        return makeRecord(
                schema,
                "id", event.getId(),
                "type", enumSymbol(schema, "type", event.getDeviceType())
        );
    }

    private GenericRecord toDeviceRemovedAvro(DeviceRemovedEvent event) {
        return makeRecord(
                DeviceRemovedEventAvro.getClassSchema(),
                "id", event.getId()
        );
    }

    private GenericRecord toScenarioAddedAvro(ScenarioAddedEvent event) {
        List<GenericRecord> conditions = event.getConditions().stream()
                .map(this::toScenarioConditionAvro)
                .toList();

        List<GenericRecord> actions = event.getActions().stream()
                .map(this::toDeviceActionAvro)
                .toList();

        return makeRecord(
                ScenarioAddedEventAvro.getClassSchema(),
                "name", event.getName(),
                "conditions", conditions,
                "actions", actions
        );
    }

    private GenericRecord toScenarioRemovedAvro(ScenarioRemovedEvent event) {
        return makeRecord(
                ScenarioRemovedEventAvro.getClassSchema(),
                "name", event.getName()
        );
    }

    private GenericRecord toScenarioConditionAvro(ScenarioCondition condition) {
        Schema schema = ScenarioConditionAvro.getClassSchema();

        return makeRecord(
                schema,
                "sensor_id", condition.getSensorId(),
                "type", enumSymbol(schema, "type", condition.getType()),
                "operation", enumSymbol(schema, "operation", condition.getOperation()),
                "value", normalizeConditionValue(condition.getType(), condition.getValue())
        );
    }

    private GenericRecord toDeviceActionAvro(DeviceAction action) {
        Schema schema = DeviceActionAvro.getClassSchema();

        return makeRecord(
                schema,
                "sensor_id", action.getSensorId(),
                "type", enumSymbol(schema, "type", action.getType()),
                "value", action.getValue()
        );
    }

    private Object normalizeConditionValue(
            HubEvent.ConditionType conditionType,
            Object value
    ) {
        if (conditionType == null) {
            throw new IllegalArgumentException("Condition type must not be null");
        }

        if (value == null) {
            return null;
        }

        return switch (conditionType) {
            case MOTION, SWITCH ->
                    normalizeBooleanConditionValue(conditionType, value);

            case LUMINOSITY, TEMPERATURE, CO2LEVEL, HUMIDITY ->
                    normalizeIntegerValue(conditionType, value);
        };
    }

    private Object normalizeBooleanConditionValue(
            HubEvent.ConditionType conditionType,
            Object value
    ) {
        if (value instanceof Boolean) {
            return value;
        }

        if (value instanceof Number) {
            Integer integerValue = normalizeIntegerValue(conditionType, value);

            if (integerValue == 0 || integerValue == 1) {
                // Сохраняем исходный формат JSON: 0/1 остаются Avro int.
                return integerValue;
            }
        }

        throw new IllegalArgumentException(
                "Value for condition type " + conditionType
                        + " must be boolean, 0, 1 or null"
        );
    }

    private Integer normalizeIntegerValue(
            HubEvent.ConditionType conditionType,
            Object value
    ) {
        if (!(value instanceof Number number)) {
            throw new IllegalArgumentException(
                    "Value for condition type " + conditionType
                            + " must be an integer or null"
            );
        }

        try {
            return new BigDecimal(number.toString()).intValueExact();
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IllegalArgumentException(
                    "Value for condition type " + conditionType
                            + " must fit into int32",
                    e
            );
        }
    }

    private GenericData.EnumSymbol enumSymbol(
            Schema recordSchema,
            String fieldName,
            Enum<?> value
    ) {
        if (value == null) {
            throw new IllegalArgumentException(
                    "Enum value for field " + fieldName + " must not be null"
            );
        }

        return new GenericData.EnumSymbol(
                recordSchema.getField(fieldName).schema(),
                value.name()
        );
    }

    private GenericRecord makeRecord(Schema schema, Object... fieldsAndValues) {
        if (fieldsAndValues.length % 2 != 0) {
            throw new IllegalArgumentException(
                    "Avro record fields must be supplied in pairs"
            );
        }

        GenericData.Record record = new GenericData.Record(schema);

        for (int i = 0; i < fieldsAndValues.length; i += 2) {
            record.put((String) fieldsAndValues[i], fieldsAndValues[i + 1]);
        }

        return record;
    }
}