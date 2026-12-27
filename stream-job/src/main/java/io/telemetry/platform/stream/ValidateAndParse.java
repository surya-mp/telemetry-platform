package io.telemetry.platform.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.telemetry.platform.common.EventEnvelope;
import io.telemetry.platform.common.EventValidator;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

class ValidateAndParse extends ProcessFunction<String, EventEnvelope> {
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();
    private final OutputTag<String> deadLetterTag;

    ValidateAndParse(OutputTag<String> deadLetterTag) { this.deadLetterTag = deadLetterTag; }

    @Override
    public void processElement(String raw, Context context, Collector<EventEnvelope> out) {
        try {
            EventEnvelope event = MAPPER.readValue(raw, EventEnvelope.class);
            var error = EventValidator.validate(event);
            if (error.isPresent()) {
                context.output(deadLetterTag, "{\"reason\":\"" + error.get().replace("\"", "\\\"") + "\",\"event\":" + raw + "}");
            } else {
                out.collect(event);
            }
        } catch (Exception exception) {
            context.output(deadLetterTag, "{\"reason\":\"unparseable event\",\"raw\":\"" + raw.replace("\\", "\\\\").replace("\"", "\\\"") + "\"}");
        }
    }
}
