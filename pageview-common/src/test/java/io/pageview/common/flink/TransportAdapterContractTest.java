package io.pageview.common.flink;

import io.pageview.common.flink.Envelopes.Transport;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * One contract, two adapters: a transport record becomes the same envelope fields whether it arrived from a Kafka
 * partition (headers, offset, LogAppendTime) or a Kinesis shard (partition key, wide sequence, arrival timestamp).
 */
class TransportAdapterContractTest {

    @ParameterizedTest
    @EnumSource(Transport.class)
    void visitKeepsBytesIdArrivalAndPosition(Transport transport) {
        String id = UUID.randomUUID().toString();
        String value = Envelopes.json(1, "SW19", 1);
        PageviewEnvelope e = transport.visit(2, id, value, 1_765_533_882_123L);
        assertThat(e.value()).isEqualTo(value.getBytes(StandardCharsets.UTF_8));
        assertThat(e.eventId()).isEqualTo(id);
        assertThat(e.eventIdValid()).isTrue();
        assertThat(e.identity()).isEqualTo(id);
        assertThat(e.kind()).isEqualTo(PageviewEnvelope.Kind.VISIT);
        assertThat(e.arrivalMillis()).isEqualTo(1_765_533_882_123L);
        assertThat(e.arrivalTrusted()).isTrue();
        assertThat(e.position().sequence()).isEqualTo(transport.sequence(2));
        assertThat(e.toString()).doesNotContain(id).doesNotContain("SW19");
    }

    @ParameterizedTest
    @EnumSource(Transport.class)
    void progressIsDecodedBeforeAnyBusinessRule(Transport transport) {
        PageviewEnvelope e = transport.progress(3, 1_000);
        assertThat(e.kind()).isEqualTo(PageviewEnvelope.Kind.PROGRESS);
        assertThat(e.value()).isEmpty();
        assertThat(e.eventId()).isNull();
    }

    @ParameterizedTest
    @EnumSource(Transport.class)
    void missingOrBrokenIdFallsBackToTheDeliveryIdentity(Transport transport) {
        PageviewEnvelope missing = transport.visit(4, null, "{}", 1_000);
        PageviewEnvelope replay = transport.visit(4, null, "{}", 2_000);
        PageviewEnvelope broken = transport.visit(5, "not-a-uuid", "{}", 1_000);
        assertThat(missing.eventIdValid()).isFalse();
        assertThat(missing.identity()).isEqualTo(replay.identity()).isNotEqualTo(broken.identity());
        assertThat(broken.eventIdValid()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(Transport.class)
    void unknownRecordKindIsFlagged(Transport transport) {
        PageviewEnvelope e = transport.unknownKind(6, 1_000);
        assertThat(e.kind()).isEqualTo(PageviewEnvelope.Kind.UNKNOWN);
    }

    @ParameterizedTest
    @EnumSource(Transport.class)
    void positionsOrderNumericallyWithinTheStream(Transport transport) {
        PageviewEnvelope first = transport.visit(2, UUID.randomUUID().toString(), "", 1_000);
        PageviewEnvelope later = transport.visit(3, UUID.randomUUID().toString(), "", 900); // clock went back
        assertThat(later.position().isAfter(first.position())).isTrue();
        assertThat(first.position().stream()).isEqualTo(later.position().stream());
    }
}
