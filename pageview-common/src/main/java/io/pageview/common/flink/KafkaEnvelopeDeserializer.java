package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import io.pageview.common.stream.SourcePosition;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.TimestampType;

import java.nio.charset.StandardCharsets;

/**
 * Kafka adapter: keeps the original value bytes and lifts the {@code event_id} and {@code record_type} headers,
 * the partition offset and the LogAppendTime into a {@link PageviewEnvelope}.
 */
public class KafkaEnvelopeDeserializer implements KafkaRecordDeserializationSchema<PageviewEnvelope> {

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<PageviewEnvelope> out) {
        out.collect(toEnvelope(record));
    }

    public static PageviewEnvelope toEnvelope(ConsumerRecord<byte[], byte[]> record) {
        String eventId = headerString(record, PageviewContract.HEADER_EVENT_ID);
        String recordType = headerString(record, PageviewContract.HEADER_RECORD_TYPE);
        boolean progress = PageviewContract.RECORD_TYPE_PROGRESS.equals(recordType);
        byte[] value = record.value() == null ? new byte[0] : record.value();
        PageviewEnvelope e = new PageviewEnvelope(
                SourcePosition.kafkaStream(record.topic(), record.partition()),
                Long.toString(record.offset()),
                record.timestamp(),
                record.timestampType() == TimestampType.LOG_APPEND_TIME,
                progress ? null : eventId,
                !progress && PageviewContract.isUuid(eventId),
                progress,
                value);
        // Any other record type is a contract violation. It is still treated as a business delivery.
        e.metadataInvalid = recordType != null && !progress;
        return e;
    }

    static String headerString(ConsumerRecord<byte[], byte[]> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Override
    public TypeInformation<PageviewEnvelope> getProducedType() {
        return TypeInformation.of(PageviewEnvelope.class);
    }
}
