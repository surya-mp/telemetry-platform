package io.telemetry.platform.api;

import java.time.Instant;

public record ContentMetric(Instant bucketStart, String contentId, long playbackCount, long totalEvents) { }
