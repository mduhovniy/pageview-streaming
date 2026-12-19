package io.pageview.raw;

import io.pageview.common.OutputLayout;
import io.pageview.common.flink.PageviewEnvelope;
import org.apache.flink.api.common.serialization.BulkWriter;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.formats.parquet.ParquetWriterFactory;
import org.apache.flink.formats.parquet.row.ParquetRowDataBuilder;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;

/**
 * Raw archive format. Each row keeps the original, unmodified value in {@code original} (binary) plus
 * {@code postcode} (string) and {@code timestamp} (64-bit epoch seconds), extracted once for routing and queries.
 * Unparseable payloads have null extracted fields. A bad key leaves parsed fields intact.
 *
 * <p>Bulk writers roll on every checkpoint, so each bucket gets one active part per checkpoint interval and a
 * committed part is never reopened.
 */
public final class RawParquet {

    static final RowType SCHEMA = RowType.of(
            new LogicalType[]{new VarBinaryType(false, VarBinaryType.MAX_LENGTH), new VarCharType(VarCharType.MAX_LENGTH),
                    new BigIntType()},
            new String[]{"original", "postcode", "timestamp"});

    private RawParquet() {
    }

    public static FileSink<PageviewEnvelope> sink(Path base) {
        Configuration parquet = new Configuration(false);
        parquet.set("parquet.compression", "ZSTD");
        var rows = ParquetRowDataBuilder.createWriterFactory(SCHEMA, parquet, true);
        return FileSink.forBulkFormat(base, new Writer(rows))
                .withBucketAssigner(new Buckets())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withOutputFileConfig(OutputFileConfig.builder()
                        .withPartPrefix(OutputLayout.PART_PREFIX).withPartSuffix(OutputLayout.RAW_SUFFIX).build())
                .build();
    }

    static RowData row(PageviewEnvelope e) {
        return GenericRowData.of(e.value(), e.postcode() == null ? null : StringData.fromString(e.postcode()), e.timestamp());
    }

    /** Valid visits by UTC event hour and source partition, everything else under {@code raw/invalid/}. */
    static final class Buckets implements BucketAssigner<PageviewEnvelope, String> {
        @Override
        public String getBucketId(PageviewEnvelope e, Context context) {
            return e.valid()
                    ? OutputLayout.rawBucket(e.eventMillis(), e.partition())
                    : OutputLayout.invalidBucket(e.brokerMillis(), e.partition());
        }

        @Override
        public SimpleVersionedSerializer<String> getSerializer() {
            return SimpleVersionedStringSerializer.INSTANCE;
        }
    }

    /** Maps each delivery to a row for Flink's Parquet row writer. */
    record Writer(ParquetWriterFactory<RowData> rows) implements BulkWriter.Factory<PageviewEnvelope> {
        @Override
        public BulkWriter<PageviewEnvelope> create(FSDataOutputStream out) throws IOException {
            BulkWriter<RowData> writer = rows.create(out);
            return new BulkWriter<>() {
                @Override
                public void addElement(PageviewEnvelope element) throws IOException {
                    writer.addElement(row(element));
                }

                @Override
                public void flush() throws IOException {
                    writer.flush();
                }

                @Override
                public void finish() throws IOException {
                    writer.finish();
                }
            };
        }
    }
}
