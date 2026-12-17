package ru.yandex.practicum.collector.mapper;

import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecordBase;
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
import ru.yandex.practicum.collector.model.HubEvent.ConditionType;
import ru.yandex.practicum.collector.model.HubEvent.DeviceAction;
import ru.yandex.practicum.collector.model.HubEvent.ScenarioCondition;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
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

    public SensorEventAvro toSensorEventAvro(SensorEvent event) {
        return setFields(
                new SensorEventAvro(),
                "id", event.getId(),
                "hubId", event.getHubId(),
                "timestamp", event.getTimestamp(),
                "payload", toSensorPayload(event)
        );
    }

    public HubEventAvro toHubEventAvro(HubEvent event) {
        return setFields(
                new HubEventAvro(),
                "hub_id", event.getHubId(),
                "timestamp", event.getTimestamp(),
                "payload", toHubPayload(event)
        );
    }

    private SpecificRecordBase toSensorPayload(SensorEvent event) {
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

    private ClimateSensorAvro toClimateSensorAvro(ClimateSensorEvent event) {
        return setFields(
                new ClimateSensorAvro(),
                "temperature_c", event.getTemperatureC(),
                "humidity", event.getHumidity(),
                "co2_level", event.getCo2Level()
        );
    }

    private LightSensorAvro toLightSensorAvro(LightSensorEvent event) {
        return setFields(
                new LightSensorAvro(),
                "link_quality", event.getLinkQuality(),
                "luminosity", event.getLuminosity()
        );
    }

    private MotionSensorAvro toMotionSensorAvro(MotionSensorEvent event) {
        return setFields(
                new MotionSensorAvro(),
                "link_quality", event.getLinkQuality(),
                "motion", event.getMotion(),
                "voltage", event.getVoltage()
        );
    }

    private SwitchSensorAvro toSwitchSensorAvro(SwitchSensorEvent event) {
        return setFields(
                new SwitchSensorAvro(),
                "state", event.getState()
        );
    }

    private TemperatureSensorAvro toTemperatureSensorAvro(
            TemperatureSensorEvent event
    ) {
        return setFields(
                new TemperatureSensorAvro(),
                "temperature_c", event.getTemperatureC(),
                "temperature_f", event.getTemperatureF()
        );
    }

    private SpecificRecordBase toHubPayload(HubEvent event) {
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

    private DeviceAddedEventAvro toDeviceAddedAvro(DeviceAddedEvent event) {
        return setFields(
                new DeviceAddedEventAvro(),
                "id", event.getId(),
                "type", DeviceTypeAvro.valueOf(event.getDeviceType().name())
        );
    }

    private DeviceRemovedEventAvro toDeviceRemovedAvro(
            DeviceRemovedEvent event
    ) {
        return setFields(
                new DeviceRemovedEventAvro(),
                "id", event.getId()
        );
    }

    private ScenarioAddedEventAvro toScenarioAddedAvro(
            ScenarioAddedEvent event
    ) {
        List<ScenarioConditionAvro> conditions = event.getConditions().stream()
                .map(this::toScenarioConditionAvro)
                .toList();

        List<DeviceActionAvro> actions = event.getActions().stream()
                .map(this::toDeviceActionAvro)
                .toList();

        return setFields(
                new ScenarioAddedEventAvro(),
                "name", event.getName(),
                "conditions", conditions,
                "actions", actions
        );
    }

    private ScenarioRemovedEventAvro toScenarioRemovedAvro(
            ScenarioRemovedEvent event
    ) {
        return setFields(
                new ScenarioRemovedEventAvro(),
                "name", event.getName()
        );
    }

    private ScenarioConditionAvro toScenarioConditionAvro(
            ScenarioCondition condition
    ) {
        return setFields(
                new ScenarioConditionAvro(),
                "sensor_id", condition.getSensorId(),
                "type", ConditionTypeAvro.valueOf(condition.getType().name()),
                "operation",
                ConditionOperationAvro.valueOf(condition.getOperation().name()),
                "value",
                normalizeConditionValue(condition.getType(), condition.getValue())
        );
    }

    private DeviceActionAvro toDeviceActionAvro(DeviceAction action) {
        return setFields(
                new DeviceActionAvro(),
                "sensor_id", action.getSensorId(),
                "type", ActionTypeAvro.valueOf(action.getType().name()),
                "value", action.getValue()
        );
    }

    private Object normalizeConditionValue(
            ConditionType conditionType,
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
            ConditionType conditionType,
            Object value
    ) {
        if (value instanceof Boolean) {
            return value;
        }

        if (value instanceof Number) {
            Integer integerValue = normalizeIntegerValue(conditionType, value);

            if (integerValue == 0 || integerValue == 1) {
                return integerValue;
            }
        }

        throw new IllegalArgumentException(
                "Value for condition type " + conditionType
                        + " must be boolean, 0, 1 or null"
        );
    }

    private Integer normalizeIntegerValue(
            ConditionType conditionType,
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

    private <T extends SpecificRecordBase> T setFields(
            T record,
            Object... fieldsAndValues
    ) {
        if (fieldsAndValues.length % 2 != 0) {
            throw new IllegalArgumentException(
                    "Avro record fields must be supplied in pairs"
            );
        }

        for (int i = 0; i < fieldsAndValues.length; i += 2) {
            String fieldName = (String) fieldsAndValues[i];
            Schema.Field field = record.getSchema().getField(fieldName);

            if (field == null) {
                throw new IllegalArgumentException(
                        "Field '" + fieldName + "' not found in Avro schema "
                                + record.getSchema().getFullName()
                );
            }

            record.put(field.pos(), fieldsAndValues[i + 1]);
        }

        return record;
    }
}