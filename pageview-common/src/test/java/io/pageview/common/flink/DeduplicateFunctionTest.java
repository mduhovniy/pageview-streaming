package io.pageview.common.flink;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.UUID;

import static io.pageview.common.flink.Envelopes.json;
import static io.pageview.common.flink.Envelopes.visit;
import static org.assertj.core.api.Assertions.assertThat;

class DeduplicateFunctionTest {

    private static KeyedOneInputStreamOperatorTestHarness<String, PageviewEnvelope, PageviewEnvelope> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new DeduplicateFunction(Duration.ofHours(1)), PageviewEnvelope::identity, Types.STRING);
    }

    @Test
    void sameIdIsSuppressedButIdenticalPayloadWithNewIdPasses() throws Exception {
        try (var h = harness()) {
            String a = UUID.randomUUID().toString();
            String payload = json(1, "SW19", 1_765_533_882L);
            h.processElement(visit(0, a, payload, 1_000), 1_000);
            h.processElement(visit(1, a, payload, 2_000), 2_000);
            h.processElement(visit(2, UUID.randomUUID().toString(), payload, 3_000), 3_000);
            assertThat(h.extractOutputValues()).extracting(event -> event.position().sequence()).containsExactly("0", "2");
        }
    }

    @Test
    void horizonIsMeasuredInArrivalTimeFromFirstArrival() throws Exception {
        try (var h = harness()) {
            String a = UUID.randomUUID().toString();
            h.processElement(visit(0, a, "{}", 0), 0);
            h.processWatermark(3_599_999);
            h.processElement(visit(1, a, "{}", 3_599_999), 3_599_999);
            h.processWatermark(3_600_000);
            h.processElement(visit(2, a, "{}", 3_600_001), 3_600_001);
            assertThat(h.extractOutputValues()).extracting(event -> event.position().sequence()).containsExactly("0", "2");
        }
    }

    @Test
    void firstResendAtExpiryStartsANewHorizonBeforeTheOldTimerFires() throws Exception {
        try (var h = harness()) {
            String id = UUID.randomUUID().toString();
            h.processElement(visit(0, id, "{}", 0), 0);
            h.processElement(visit(1, id, "{}", 3_599_999), 3_599_999);
            h.processElement(visit(2, id, "{}", 3_600_000), 3_600_000);
            h.processWatermark(3_600_000);
            h.processElement(visit(3, id, "{}", 3_600_001), 3_600_001);
            h.processElement(visit(4, id, "{}", 7_200_001), 7_200_001);
            assertThat(h.extractOutputValues()).extracting(event -> event.position().sequence()).containsExactly("0", "2", "4");
        }
    }

    @Test
    void missingIdFallsBackToDeliveryIdentity() throws Exception {
        try (var h = harness()) {
            h.processElement(visit(5, null, "{}", 0), 0);
            h.processElement(visit(6, null, "{}", 0), 0);
            h.processElement(visit(5, "not-a-uuid", "{}", 0), 0);
            // Offsets 5 and 6 are distinct deliveries; offset 5 again is a replay of the same delivery.
            assertThat(h.extractOutputValues()).extracting(event -> event.position().sequence()).containsExactly("5", "6");
        }
    }

    /** The same rule on both adapters: ids, not positions or payloads, decide. */
    @ParameterizedTest
    @EnumSource(Envelopes.Transport.class)
    void contractHoldsOnBothTransports(Envelopes.Transport transport) throws Exception {
        try (var h = harness()) {
            String a = UUID.randomUUID().toString();
            String payload = json(1, "SW19", 1_765_533_882L);
            h.processElement(transport.visit(0, a, payload, 1_000), 1_000);
            h.processElement(transport.visit(1, a, payload, 900), 900);       // arrival clock went back: still a repeat
            h.processElement(transport.visit(2, UUID.randomUUID().toString(), payload, 1_100), 1_100);
            h.processElement(transport.visit(3, null, payload, 1_200), 1_200);
            h.processElement(transport.visit(3, null, payload, 1_300), 1_300); // replay of the same delivery
            assertThat(h.extractOutputValues()).extracting(event -> event.position().sequence())
                    .containsExactly(transport.sequence(0), transport.sequence(2), transport.sequence(3));
        }
    }
}
