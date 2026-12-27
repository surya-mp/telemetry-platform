package io.telemetry.platform.api;

import com.datastax.oss.driver.api.core.CqlSession;
import java.net.InetSocketAddress;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class CassandraConfiguration {
    @Bean(destroyMethod = "close")
    CqlSession cqlSession(@Value("${telemetry.cassandra.host}") String host,
                          @Value("${telemetry.cassandra.port}") int port) {
        var session = CqlSession.builder().addContactPoint(new InetSocketAddress(host, port)).withLocalDatacenter("datacenter1").build();
        session.execute("CREATE KEYSPACE IF NOT EXISTS telemetry WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
        session.execute("CREATE TABLE IF NOT EXISTS telemetry.content_metrics (bucket_start timestamp, content_id text, playback_count bigint, total_events bigint, PRIMARY KEY ((bucket_start), content_id))");
        return session;
    }
}
