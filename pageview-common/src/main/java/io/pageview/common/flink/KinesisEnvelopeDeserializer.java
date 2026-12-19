package io.pageview.common.flink;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kinesis.source.serialization.KinesisDeserializationSchema;
import org.apache.flink.util.Collector;
import software.amazon.awssdk.services.kinesis.model.Record;

import java.time.Instant;

/**
 * Kinesis adapter: the partition key is the event ID and the shard ID is the partition label. Records are never
 * aggregated (no KPL). {@code ApproximateArrivalTimestamp} is kept for validation and diagnostics only.
 */
public class KinesisEnvelopeDeserializer implements KinesisDeserializationSchema<PageviewEnvelope> {

    private final DeliveryFilter filter;

    public KinesisEnvelopeDeserializer(DeliveryFilter filter) {
        this.filter = filter;
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        filter.open(context.getMetricGroup());
    }

    @Override
    public void deserialize(Record record, String streamArn, String shardId, Collector<PageviewEnvelope> out) {
        PageviewEnvelope delivery = toEnvelope(record, shardId);
        if (filter.admit(delivery)) {
            out.collect(delivery);
        }
    }

    public static PageviewEnvelope toEnvelope(Record record, String shardId) {
        Instant arrival = record.approximateArrivalTimestamp();
        byte[] value = record.data() == null ? null : record.data().asByteArray();
        return PageviewEnvelope.of(shardId, record.partitionKey(), arrival == null ? 0L : arrival.toEpochMilli(), value);
    }

    @Override
    public TypeInformation<PageviewEnvelope> getProducedType() {
        return TypeInformation.of(PageviewEnvelope.class);
    }
}
