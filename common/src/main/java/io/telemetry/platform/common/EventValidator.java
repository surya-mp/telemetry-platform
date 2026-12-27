package io.telemetry.platform.common;

import java.time.Instant;
import java.util.Optional;

public final class EventValidator {
    private EventValidator() { }

    public static Optional<String> validate(EventEnvelope event) {
        if (event == null) return Optional.of("event is null");
        if (event.eventId() == null || event.eventId().isBlank()) return Optional.of("event_id is required");
        if (event.schemaVersion() != 1) return Optional.of("unsupported schema_version: " + event.schemaVersion());
        if (event.eventType() == null) return Optional.of("event_type is required");
        if (event.eventTime() == null) return Optional.of("event_time is required");
        if (event.eventTime().isAfter(Instant.now().plusSeconds(300))) return Optional.of("event_time is too far in the future");
        if (event.userId() == null || event.userId().isBlank()) return Optional.of("user_id is required");
        if (event.service() == null || event.service().isBlank()) return Optional.of("service is required");
        if (event.eventType() == EventType.PLAYBACK && (event.contentId() == null || event.contentId().isBlank())) {
            return Optional.of("content_id is required for playback events");
        }
        return Optional.empty();
    }
}
