package io.pageview.generator.stream;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The producer side of the transport contract and the delay step, with pre-timestamped fixtures. */
class GeneratorJobTest {

    private static Visit visit(boolean late, boolean duplicate) {
        String json = "{\"user_id\":42,\"postcode\":\"SW19\",\"webpage\":\"w\",\"timestamp\":1765533882}";
        return new Visit(UUID.randomUUID().toString(), json.getBytes(StandardCharsets.UTF_8), late, duplicate);
    }

    @Test
    void kafkaKeyIsTheEventIdAndTheValueIsUnchanged() {
        Visit v = visit(false, false);
        ProducerRecord<byte[], byte[]> r = new PageviewSink.KafkaSerializer("pageviews").serialize(v, null, null);
        assertThat(r.topic()).isEqualTo("pageviews");
        assertThat(r.partition()).isNull();
        assertThat(r.timestamp()).isNull();
        assertThat(new String(r.key(), StandardCharsets.UTF_8)).isEqualTo(v.eventId());
        assertThat(r.value()).isEqualTo(v.value());
        assertThat(r.headers().toArray()).isEmpty();
    }

    @Test
    void lateVisitsWaitForTheirTimerAndDuplicatesFollowTheirOriginal() throws Exception {
        try (var h = ProcessFunctionTestHarnesses.forKeyedProcessFunction(new DelayVisits(2), Visit::eventId, Types.STRING)) {
            h.setProcessingTime(0);
            Visit onTime = visit(false, true);
            Visit late = visit(true, true);
            h.processElement(onTime, 0);
            h.processElement(late, 0);
            assertThat(h.extractOutputValues()).extracting(Visit::eventId).containsExactly(onTime.eventId(), onTime.eventId());

            h.setProcessingTime(119_999);
            assertThat(h.extractOutputValues()).hasSize(2);
            h.setProcessingTime(120_000);
            assertThat(h.extractOutputValues()).extracting(Visit::eventId)
                    .containsExactly(onTime.eventId(), onTime.eventId(), late.eventId(), late.eventId());
            // The same bytes travel with the retry.
            assertThat(h.extractOutputValues().get(3).value()).isEqualTo(late.value());
            assertThat(h.numKeyedStateEntries()).isZero();
        }
    }

    @Test
    void trafficAllowsThreeThousandVisitsPerSecond() {
        assertThat(TrafficConfig.from(io.pageview.common.Settings.of(Map.of("TPS", "3000"))).tps()).isEqualTo(3000);
        assertThat(TrafficConfig.from(io.pageview.common.Settings.of(Map.of())).tps()).isEqualTo(1);
        assertThatThrownBy(() -> new TrafficConfig(3001, 0, 2, 0, 1)).hasMessageContaining("1 to 3000");
        assertThatThrownBy(() -> new TrafficConfig(3000, 10, 30, 0, 1)).hasMessageContaining("delayed visits");
    }
}
