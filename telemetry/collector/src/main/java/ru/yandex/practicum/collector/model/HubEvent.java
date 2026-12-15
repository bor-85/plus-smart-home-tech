package ru.yandex.practicum.collector.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.time.Instant;

@Data
@JsonTypeInfo(
        use = JsonTypeInfo.Id.NAME,
        include = JsonTypeInfo.As.EXISTING_PROPERTY,
        property = "type"
)
@JsonSubTypes({
        @JsonSubTypes.Type(value = DeviceAddedEvent.class, name = "DEVICE_ADDED"),
        @JsonSubTypes.Type(value = DeviceRemovedEvent.class, name = "DEVICE_REMOVED"),
        @JsonSubTypes.Type(value = ScenarioAddedEvent.class, name = "SCENARIO_ADDED"),
        @JsonSubTypes.Type(value = ScenarioRemovedEvent.class, name = "SCENARIO_REMOVED")
})
public abstract class HubEvent {

    @NotBlank
    private String hubId;

    @NotNull
    private Instant timestamp = Instant.now();

    @JsonProperty("type")
    @NotNull
    public abstract HubEventType getType();

    public enum HubEventType {
        DEVICE_ADDED,
        DEVICE_REMOVED,
        SCENARIO_ADDED,
        SCENARIO_REMOVED
    }

    public enum DeviceType {
        MOTION_SENSOR,
        TEMPERATURE_SENSOR,
        LIGHT_SENSOR,
        CLIMATE_SENSOR,
        SWITCH_SENSOR
    }

    public enum ConditionType {
        MOTION,
        LUMINOSITY,
        SWITCH,
        TEMPERATURE,
        CO2LEVEL,
        HUMIDITY
    }

    public enum ConditionOperation {
        EQUALS,
        GREATER_THAN,
        LOWER_THAN
    }

    public enum ActionType {
        ACTIVATE,
        DEACTIVATE,
        INVERSE,
        SET_VALUE
    }

    @Data
    public static class ScenarioCondition {

        @NotBlank
        private String sensorId;

        @NotNull
        private ConditionType type;

        @NotNull
        private ConditionOperation operation;

        private Object value;
    }

    @Data
    public static class DeviceAction {

        @NotBlank
        private String sensorId;

        @NotNull
        private ActionType type;

        private Integer value;
    }
}