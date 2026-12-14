package io.pageview.generator.stream;

import io.pageview.common.PageviewContract;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/** The producer side of the transport contract. */
class GeneratorJobTest {

    @Test
    void kafkaRecordsFollowTheHeaderContract() {
        var serializer = new PageviewSink.KafkaSerializer("pageviews");
        OutgoingRecord visit = OutgoingRecord.visit("6f1c1c4e-1f9b-4d55-9b5c-2b1d7f0e6a11", 42, 1L,
                "{}".getBytes(StandardCharsets.UTF_8));
        ProducerRecord<byte[], byte[]> v = serializer.serialize(visit, null, null);
        assertThat(v.topic()).isEqualTo("pageviews");
        assertThat(v.timestamp()).isNull();
        assertThat(new String(v.key(), StandardCharsets.UTF_8)).isEqualTo("42");
        assertThat(new String(v.headers().lastHeader(PageviewContract.HEADER_EVENT_ID).value(), StandardCharsets.UTF_8))
                .isEqualTo(visit.eventId);
        assertThat(v.value()).isEqualTo(visit.value);

        ProducerRecord<byte[], byte[]> p = serializer.serialize(OutgoingRecord.progressRecord(), null, null);
        assertThat(p.key()).isNull();
        assertThat(p.value()).isEmpty();
        assertThat(new String(p.headers().lastHeader(PageviewContract.HEADER_RECORD_TYPE).value(), StandardCharsets.UTF_8))
                .isEqualTo("progress");
        assertThat(p.headers().lastHeader(PageviewContract.HEADER_EVENT_ID)).isNull();
    }

    @Test
    void kinesisPartitionKeysCarryTheIdentity() {
        OutgoingRecord visit = OutgoingRecord.visit("6f1c1c4e-1f9b-4d55-9b5c-2b1d7f0e6a11", 42, 1L, new byte[0]);
        assertThat(visit.kinesisPartitionKey()).isEqualTo("v1:visit:6f1c1c4e-1f9b-4d55-9b5c-2b1d7f0e6a11");
        assertThat(OutgoingRecord.progressRecord().kinesisPartitionKey()).isEqualTo("v1:progress");
    }
}
