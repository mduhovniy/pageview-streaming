package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.TimestampType;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/** Keeps the original value bytes and lifts the headers and broker metadata into a {@link KafkaEnvelope}. */
public class EnvelopeDeserializer implements KafkaRecordDeserializationSchema<KafkaEnvelope> {

    private static final long serialVersionUID = 1L;

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<KafkaEnvelope> out) {
        out.collect(toEnvelope(record));
    }

    public static KafkaEnvelope toEnvelope(ConsumerRecord<byte[], byte[]> record) {
        String eventId = headerString(record, PageviewContract.HEADER_EVENT_ID);
        String recordType = headerString(record, PageviewContract.HEADER_RECORD_TYPE);
        boolean progress = PageviewContract.RECORD_TYPE_PROGRESS.equals(recordType);
        byte[] value = record.value() == null ? new byte[0] : record.value();
        return new KafkaEnvelope(
                record.topic(),
                record.partition(),
                record.offset(),
                record.timestamp(),
                record.timestampType() == TimestampType.LOG_APPEND_TIME,
                eventId,
                isUuid(eventId),
                progress,
                value);
    }

    static String headerString(ConsumerRecord<byte[], byte[]> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    static boolean isUuid(String s) {
        if (s == null || s.length() != 36) {
            return false;
        }
        try {
            UUID.fromString(s);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    @Override
    public TypeInformation<KafkaEnvelope> getProducedType() {
        return TypeInformation.of(KafkaEnvelope.class);
    }
}
