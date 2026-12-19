package io.pageview.common.flink;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static io.pageview.common.flink.Envelopes.delivery;
import static io.pageview.common.flink.Envelopes.json;
import static org.assertj.core.api.Assertions.assertThat;

class DeduplicateFunctionTest {

    private static final String PAYLOAD = json(1, "SW19", 1_765_533_882L);

    private static KeyedOneInputStreamOperatorTestHarness<String, PageviewEnvelope, PageviewEnvelope> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new DeduplicateFunction(Duration.ofSeconds(600)), PageviewEnvelope::dedupKey, Types.STRING);
    }

    @Test
    void sameIdIsSuppressedButIdenticalPayloadWithNewIdPasses() throws Exception {
        try (var h = harness()) {
            String a = UUID.randomUUID().toString();
            h.processElement(delivery(0, a, PAYLOAD, 1), 1);
            h.processElement(delivery(1, a, PAYLOAD, 2), 2);
            h.processElement(delivery(0, UUID.randomUUID().toString(), PAYLOAD, 3), 3);
            assertThat(h.extractOutputValues()).extracting(PageviewEnvelope::brokerMillis).containsExactly(1L, 3L);
        }
    }

    /** A repeat at 599 s does not extend the horizon; at 600 s the ID is accepted again. */
    @Test
    void horizonRunsFromTheFirstAcceptanceInProcessingTime() throws Exception {
        try (var h = harness()) {
            String id = UUID.randomUUID().toString();
            h.setStateTtlProcessingTime(0);
            h.processElement(delivery(0, id, PAYLOAD, 1), 0);
            h.setStateTtlProcessingTime(599_000);
            h.processElement(delivery(0, id, PAYLOAD, 2), 0);
            h.setStateTtlProcessingTime(600_000);
            h.processElement(delivery(0, id, PAYLOAD, 3), 0);
            h.setStateTtlProcessingTime(1_199_999);
            h.processElement(delivery(0, id, PAYLOAD, 4), 0);
            assertThat(h.extractOutputValues()).extracting(PageviewEnvelope::brokerMillis).containsExactly(1L, 3L);
        }
    }
}
