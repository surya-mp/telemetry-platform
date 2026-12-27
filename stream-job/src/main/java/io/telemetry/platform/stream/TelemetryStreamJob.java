package io.telemetry.platform.stream;

import io.telemetry.platform.common.EventEnvelope;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.OutputTag;

public class TelemetryStreamJob {
    public static void main(String[] args) throws Exception {
        String brokers = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String rawTopic = env("RAW_EVENTS_TOPIC", "telemetry.raw.v1");
        String dlqTopic = env("DLQ_TOPIC", "telemetry.dlq.v1");
        var environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        environment.getCheckpointConfig().setCheckpointTimeout(60_000);
        environment.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);

        KafkaSource<String> source = KafkaSource.<String>builder().setBootstrapServers(brokers).setTopics(rawTopic)
                .setGroupId("telemetry-flink-v1").setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        OutputTag<String> deadLetters = new OutputTag<>("dead-letters", TypeInformation.of(String.class));
        SingleOutputStreamOperator<EventEnvelope> validated = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "raw-events")
                .process(new ValidateAndParse(deadLetters)).returns(EventEnvelope.class);

        KafkaSink<String> dlqSink = KafkaSink.<String>builder().setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(dlqTopic).setValueSerializationSchema(new SimpleStringSchema()).build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
        validated.getSideOutput(deadLetters).sinkTo(dlqSink).name("dead-letter-kafka-sink");

        DataStream<EventEnvelope> unique = validated
                .assignTimestampsAndWatermarks(WatermarkStrategy.<EventEnvelope>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                        .withTimestampAssigner((event, timestamp) -> event.eventTime().toEpochMilli()))
                .keyBy(EventEnvelope::userId).process(new DeduplicateByEventId(Duration.ofMinutes(Long.parseLong(env("DEDUPLICATION_TTL_MINUTES", "60"))))).name("deduplicate-event-id");

        IcebergEventArchive.attach(unique, IcebergConfig.fromEnvironment());

        unique.filter(event -> event.contentId() != null)
                .keyBy(EventEnvelope::contentId)
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .aggregate(new PlaybackCountAggregate(), new WindowToMetric())
                .addSink(new CassandraMetricSink(env("CASSANDRA_HOST", "cassandra"), Integer.parseInt(env("CASSANDRA_PORT", "9042")), env("CASSANDRA_KEYSPACE", "telemetry")))
                .name("cassandra-content-metrics");

        environment.execute("telemetry-platform-stream-job");
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
