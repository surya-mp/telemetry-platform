package io.telemetry.platform.producer;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "telemetry.synthetic")
public record SyntheticEventProperties(
        int eventsPerSecond,
        double invalidRate,
        double duplicateRate,
        int userCardinality,
        int contentCardinality) {
}
