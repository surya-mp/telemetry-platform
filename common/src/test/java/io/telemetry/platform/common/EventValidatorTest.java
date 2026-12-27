package io.telemetry.platform.common;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EventValidatorTest {
    @Test
    void rejectsPlaybackWithoutContent() {
        var event = new EventEnvelope("event-1", 1, EventType.PLAYBACK, Instant.now(), "user-1", null, "playback", Map.of());
        assertTrue(EventValidator.validate(event).isPresent());
    }
}
