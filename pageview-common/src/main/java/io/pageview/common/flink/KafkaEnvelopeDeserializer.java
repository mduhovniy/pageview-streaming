package io.pageview.common.flink;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;

/** Kafka adapter: the record key is the event ID, the value keeps its original bytes. */
public class KafkaEnvelopeDeserializer implements KafkaRecordDeserializationSchema<PageviewEnvelope> {

    private final DeliveryFilter filter;

    public KafkaEnvelopeDeserializer(DeliveryFilter filter) {
        this.filter = filter;
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        filter.open(context.getMetricGroup());
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<PageviewEnvelope> out) {
        PageviewEnvelope delivery = toEnvelope(record);
        if (filter.admit(delivery)) {
            out.collect(delivery);
        }
    }

    public static PageviewEnvelope toEnvelope(ConsumerRecord<byte[], byte[]> record) {
        String eventId = record.key() == null ? null : new String(record.key(), StandardCharsets.UTF_8);
        return PageviewEnvelope.of(partitionLabel(record.partition()), eventId, record.timestamp(), record.value());
    }

    /** The label used in raw paths, for example {@code kafka-0}. */
    public static String partitionLabel(int partition) {
        return "kafka-" + partition;
    }

    @Override
    public TypeInformation<PageviewEnvelope> getProducedType() {
        return TypeInformation.of(PageviewEnvelope.class);
    }
}
