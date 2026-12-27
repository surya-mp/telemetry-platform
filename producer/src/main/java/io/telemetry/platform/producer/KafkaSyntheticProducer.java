package io.telemetry.platform.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.telemetry.platform.common.EventEnvelope;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class KafkaSyntheticProducer {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final SyntheticEventGenerator generator;
    private final SyntheticEventProperties properties;
    private final String topic;
    private final Counter published;

    KafkaSyntheticProducer(KafkaTemplate<String, String> kafka, ObjectMapper objectMapper, SyntheticEventGenerator generator,
                           SyntheticEventProperties properties, @Value("${telemetry.kafka.raw-topic}") String topic,
                           MeterRegistry registry) {
        this.kafka = kafka; this.objectMapper = objectMapper; this.generator = generator; this.properties = properties; this.topic = topic;
        this.published = Counter.builder("telemetry_events_published_total").register(registry);
    }

    @Scheduled(fixedDelayString = "${telemetry.synthetic.tick-ms:100}")
    void publishBatch() {
        if (properties.eventsPerSecond() <= 0) return;
        int batchSize = Math.max(1, properties.eventsPerSecond() / 10);
        for (int i = 0; i < batchSize; i++) {
            EventEnvelope event = generator.next();
            if (generator.shouldBeInvalid()) event = generator.invalid(event);
            publish(event);
            if (generator.shouldDuplicate()) publish(event);
        }
    }

    void publish(EventEnvelope event) {
        try {
            kafka.send(topic, event.userId(), objectMapper.writeValueAsString(event));
            published.increment();
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Could not serialize synthetic event", ex);
        }
    }
}
