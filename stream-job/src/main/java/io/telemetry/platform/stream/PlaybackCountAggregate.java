package io.telemetry.platform.stream;

import io.telemetry.platform.common.EventEnvelope;
import io.telemetry.platform.common.EventType;
import org.apache.flink.api.common.functions.AggregateFunction;

class PlaybackCountAggregate implements AggregateFunction<EventEnvelope, long[], long[]> {
    @Override public long[] createAccumulator() { return new long[] {0, 0}; }
    @Override public long[] add(EventEnvelope event, long[] accumulator) {
        accumulator[1]++;
        if (event.eventType() == EventType.PLAYBACK) accumulator[0]++;
        return accumulator;
    }
    @Override public long[] getResult(long[] accumulator) { return accumulator; }
    @Override public long[] merge(long[] left, long[] right) { return new long[] {left[0] + right[0], left[1] + right[1]}; }
}
