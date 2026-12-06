package io.tessera.positions;

import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;

/**
 * Iceberg sinks through the REST catalog (pointers in Postgres, files in S3/SeaweedFS). FlinkSink is
 * the two-phase commit sink: data files are written continuously but committed to a table snapshot
 * only when a checkpoint completes, so a restart never duplicates or loses rows (P04 §10).
 */
final class IcebergSinks {
    private IcebergSinks() {}

    static CatalogLoader catalog(Map<String, String> env) {
        Map<String, String> props = Map.of(
                "uri", env.getOrDefault("TESSERA_ICEBERG_REST_URI", "http://iceberg-rest:8181"),
                "warehouse", "s3://warehouse/",
                "io-impl", "org.apache.iceberg.aws.s3.S3FileIO",
                "s3.endpoint", env.getOrDefault("TESSERA_S3_ENDPOINT", "http://seaweedfs:8333"),
                "s3.path-style-access", "true",
                "s3.access-key-id", env.getOrDefault("TESSERA_S3_ACCESS_KEY", ""),
                "s3.secret-access-key", env.getOrDefault("TESSERA_S3_SECRET_KEY", ""),
                "client.region", env.getOrDefault("TESSERA_S3_REGION", "us-east-1"));
        return CatalogLoader.rest("tessera", new org.apache.hadoop.conf.Configuration(), props);
    }

    static void append(DataStream<RowData> rows, CatalogLoader catalog, String namespace, String table, String uid) {
        FlinkSink.forRowData(rows)
                .tableLoader(TableLoader.fromCatalog(catalog, TableIdentifier.of(namespace, table)))
                .uidPrefix(uid)
                .append();
    }
}
