package io.telemetry.platform.producer;

import io.telemetry.platform.common.EventEnvelope;
import io.telemetry.platform.common.EventValidator;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** A small local ingress endpoint for replaying real or fixture data into Kafka. */
@RestController
@RequestMapping("/api/v1/events")
class EventIngestController {
    private final KafkaSyntheticProducer producer;

    EventIngestController(KafkaSyntheticProducer producer) { this.producer = producer; }

    @PostMapping
    ResponseEntity<?> ingest(@RequestBody EventEnvelope event) {
        var error = EventValidator.validate(event);
        if (error.isPresent()) return ResponseEntity.badRequest().body(Map.of("error", error.get()));
        producer.publish(event);
        return ResponseEntity.accepted().body(Map.of("eventId", event.eventId(), "status", "accepted"));
    }
}
