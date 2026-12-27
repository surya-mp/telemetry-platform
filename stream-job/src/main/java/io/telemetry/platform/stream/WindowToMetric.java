package io.telemetry.platform.stream;

import java.time.Instant;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.util.Collector;

class WindowToMetric extends ProcessWindowFunction<long[], ContentMetric, String, TimeWindow> {
    @Override
    public void process(String contentId, Context context, Iterable<long[]> values, Collector<ContentMetric> out) {
        long[] counts = values.iterator().next();
        out.collect(new ContentMetric(Instant.ofEpochMilli(context.window().getStart()), contentId, counts[0], counts[1]));
    }
}
