package io.telemetry.platform.producer;

import io.telemetry.platform.common.EventEnvelope;
import io.telemetry.platform.common.EventType;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

@Component
class SyntheticEventGenerator {
    private final SyntheticEventProperties properties;

    SyntheticEventGenerator(SyntheticEventProperties properties) {
        this.properties = properties;
    }

    EventEnvelope next() {
        var random = ThreadLocalRandom.current();
        var type = EventType.values()[random.nextInt(EventType.values().length)];
        var contentId = type == EventType.PLAYBACK ? "content-" + random.nextInt(properties.contentCardinality()) : null;
        var userId = "user-" + random.nextInt(properties.userCardinality());
        return new EventEnvelope(
                UUID.randomUUID().toString(), 1, type, Instant.now().minusMillis(random.nextLong(0, 4_000)),
                userId, contentId, type == EventType.PLAYBACK ? "playback-service" : "application-service",
                Map.of("region", random.nextBoolean() ? "us-central" : "us-east", "session_id", UUID.randomUUID().toString()));
    }

    EventEnvelope invalid(EventEnvelope event) {
        return new EventEnvelope(event.eventId(), 99, event.eventType(), event.eventTime(), event.userId(), event.contentId(), event.service(), event.attributes());
    }

    boolean shouldBeInvalid() { return ThreadLocalRandom.current().nextDouble() < properties.invalidRate(); }
    boolean shouldDuplicate() { return ThreadLocalRandom.current().nextDouble() < properties.duplicateRate(); }
}
