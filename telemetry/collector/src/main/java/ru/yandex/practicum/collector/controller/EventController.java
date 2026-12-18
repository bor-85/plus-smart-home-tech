package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.collector.model.HubEvent;
import ru.yandex.practicum.collector.model.SensorEvent;
import ru.yandex.practicum.collector.service.CollectorService;

@RestController
@RequestMapping("/events")
public class EventController {

    private final CollectorService collectorService;

    public EventController(CollectorService collectorService) {
        this.collectorService = collectorService;
    }

    @PostMapping(value = "/sensors", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Void> collectSensorEvent(@Valid @RequestBody SensorEvent event) {
        collectorService.collectSensorEvent(event);
        return ResponseEntity.ok().build();
    }

    @PostMapping(value = "/hubs", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Void> collectHubEvent(@Valid @RequestBody HubEvent event) {
        collectorService.collectHubEvent(event);
        return ResponseEntity.ok().build();
    }
}