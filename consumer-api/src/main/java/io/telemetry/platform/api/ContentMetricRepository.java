package io.telemetry.platform.api;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import java.time.Instant;
import java.util.Optional;
import org.springframework.stereotype.Repository;

@Repository
class ContentMetricRepository {
    private final CqlSession session;
    private final PreparedStatement select;

    ContentMetricRepository(CqlSession session) {
        this.session = session;
        this.select = session.prepare("SELECT bucket_start, content_id, playback_count, total_events FROM telemetry.content_metrics WHERE bucket_start = ? AND content_id = ?");
    }

    Optional<ContentMetric> find(Instant bucketStart, String contentId) {
        var row = session.execute(select.bind(bucketStart, contentId)).one();
        if (row == null) return Optional.empty();
        return Optional.of(new ContentMetric(row.getInstant("bucket_start"), row.getString("content_id"), row.getLong("playback_count"), row.getLong("total_events")));
    }
}
