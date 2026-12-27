package io.telemetry.platform.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.telemetry.platform.common.EventEnvelope;
import java.time.ZoneOffset;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.types.Row;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.types.Types;

/** Appends validated, deduplicated events to a partitioned Iceberg history table. */
final class IcebergEventArchive {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "event_id", Types.StringType.get()),
            Types.NestedField.required(2, "schema_version", Types.IntegerType.get()),
            Types.NestedField.required(3, "event_type", Types.StringType.get()),
            Types.NestedField.required(4, "event_time", Types.StringType.get()),
            Types.NestedField.required(5, "event_date", Types.StringType.get()),
            Types.NestedField.required(6, "user_id", Types.StringType.get()),
            Types.NestedField.optional(7, "content_id", Types.StringType.get()),
            Types.NestedField.required(8, "service", Types.StringType.get()),
            Types.NestedField.required(9, "attributes_json", Types.StringType.get()));
    private static final TableSchema FLINK_SCHEMA = TableSchema.builder()
            .field("event_id", DataTypes.STRING().notNull()).field("schema_version", DataTypes.INT().notNull())
            .field("event_type", DataTypes.STRING().notNull()).field("event_time", DataTypes.STRING().notNull())
            .field("event_date", DataTypes.STRING().notNull()).field("user_id", DataTypes.STRING().notNull())
            .field("content_id", DataTypes.STRING()).field("service", DataTypes.STRING().notNull())
            .field("attributes_json", DataTypes.STRING().notNull()).build();

    private IcebergEventArchive() { }

    static void attach(DataStream<EventEnvelope> events, IcebergConfig config) {
        var properties = Map.of(
                "uri", config.catalogUri(), "warehouse", config.warehouse(),
                "s3.endpoint", config.s3Endpoint(), "s3.access-key-id", config.accessKey(),
                "s3.secret-access-key", config.secretKey(), "s3.path-style-access", "true",
                "s3.region", "us-east-1");
        CatalogLoader catalogLoader = CatalogLoader.rest("telemetry", new Configuration(), properties);
        var catalog = catalogLoader.loadCatalog();
        Namespace namespace = Namespace.of("telemetry");
        SupportsNamespaces namespaceCatalog = (SupportsNamespaces) catalog;
        if (!namespaceCatalog.namespaceExists(namespace)) namespaceCatalog.createNamespace(namespace);
        TableIdentifier identifier = TableIdentifier.of(namespace, "events");
        if (!catalog.tableExists(identifier)) {
            catalog.createTable(identifier, SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("event_date").identity("event_type").build(),
                    Map.of("format-version", "2", "write.format.default", "parquet"));
        }
        Table table = catalog.loadTable(identifier);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader, identifier);
        DataStream<Row> rows = events.map(event -> Row.of(
                event.eventId(), event.schemaVersion(), event.eventType().name(), event.eventTime().toString(),
                event.eventTime().atZone(ZoneOffset.UTC).toLocalDate().toString(), event.userId(), event.contentId(),
                event.service(), JSON.writeValueAsString(event.attributes())), TypeInformation.of(Row.class));
        FlinkSink.forRow(rows, FLINK_SCHEMA).table(table).tableLoader(tableLoader).append();
    }
}
