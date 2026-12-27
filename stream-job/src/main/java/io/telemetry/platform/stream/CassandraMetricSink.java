package io.telemetry.platform.stream;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import java.net.InetSocketAddress;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

class CassandraMetricSink extends RichSinkFunction<ContentMetric> {
    private final String host;
    private final int port;
    private final String keyspace;
    private transient CqlSession session;
    private transient PreparedStatement insert;

    CassandraMetricSink(String host, int port, String keyspace) {
        this.host = host; this.port = port; this.keyspace = keyspace;
    }

    @Override
    public void open(Configuration parameters) {
        session = CqlSession.builder().addContactPoint(new InetSocketAddress(host, port)).withLocalDatacenter("datacenter1").build();
        session.execute("CREATE KEYSPACE IF NOT EXISTS " + CqlIdentifier.fromCql(keyspace).asInternal() + " WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
        session.execute("CREATE TABLE IF NOT EXISTS " + keyspace + ".content_metrics (bucket_start timestamp, content_id text, playback_count bigint, total_events bigint, PRIMARY KEY ((bucket_start), content_id))");
        // The deterministic (bucket_start, content_id) primary key makes replays overwrite the same row.
        insert = session.prepare("INSERT INTO " + keyspace + ".content_metrics (bucket_start, content_id, playback_count, total_events) VALUES (?, ?, ?, ?)");
    }

    @Override
    public void invoke(ContentMetric metric, Context context) {
        session.execute(insert.bind(metric.bucketStart(), metric.contentId(), metric.playbackCount(), metric.totalEvents()));
    }

    @Override
    public void close() { if (session != null) session.close(); }
}
