package io.telemetry.platform.stream;

import io.telemetry.platform.common.EventEnvelope;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import java.time.Duration;

/** Deduplicates within a bounded processing-time TTL, preventing unbounded keyed state. */
class DeduplicateByEventId extends KeyedProcessFunction<String, EventEnvelope, EventEnvelope> {
    private final long ttlMillis;
    private transient MapState<String, Long> seen;

    DeduplicateByEventId(Duration ttl) { this.ttlMillis = ttl.toMillis(); }

    @Override
    public void open(Configuration parameters) {
        seen = getRuntimeContext().getMapState(new MapStateDescriptor<>("seen-event-ids", Types.STRING, Types.LONG));
    }

    @Override
    public void processElement(EventEnvelope event, Context context, Collector<EventEnvelope> out) throws Exception {
        long now = context.timerService().currentProcessingTime();
        Long expiresAt = seen.get(event.eventId());
        if (expiresAt == null || expiresAt <= now) {
            long nextExpiry = now + ttlMillis;
            seen.put(event.eventId(), nextExpiry);
            context.timerService().registerProcessingTimeTimer(nextExpiry);
            out.collect(event);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<EventEnvelope> out) throws Exception {
        for (var entry : seen.entries()) {
            if (entry.getValue() <= timestamp) seen.remove(entry.getKey());
        }
    }
}
