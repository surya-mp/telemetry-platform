package io.telemetry.platform.api;

import java.time.Instant;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/metrics")
class MetricController {
    private final ContentMetricRepository repository;

    MetricController(ContentMetricRepository repository) { this.repository = repository; }

    @GetMapping("/content/{contentId}")
    ResponseEntity<ContentMetric> byBucket(@PathVariable String contentId,
                                           @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant bucketStart) {
        return repository.find(bucketStart, contentId).map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.notFound().build());
    }
}
