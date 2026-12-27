package io.telemetry.platform.common;

import java.time.Instant;
import java.util.Map;

/** Versioned contract shared by producers and stream consumers. */
public record EventEnvelope(
        String eventId,
        int schemaVersion,
        EventType eventType,
        Instant eventTime,
        String userId,
        String contentId,
        String service,
        Map<String, Object> attributes) {
}
