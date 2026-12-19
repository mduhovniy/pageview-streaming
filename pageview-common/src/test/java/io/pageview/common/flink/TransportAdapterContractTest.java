package io.pageview.common.flink;

import io.pageview.common.flink.Envelopes.Transport;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** One contract, two adapters: the key is the event ID and the value keeps its original bytes. */
class TransportAdapterContractTest {

    @ParameterizedTest
    @EnumSource(Transport.class)
    void visitKeepsBytesIdPartitionAndParsedFields(Transport transport) {
        String id = UUID.randomUUID().toString();
        // Whitespace and a line break must survive untouched.
        String value = "{\"user_id\": 1,\n \"postcode\":\"SW19\",\"webpage\":\"w\",\"timestamp\":1765533882}";
        PageviewEnvelope e = transport.delivery(2, id, value, 1_765_533_882_123L);
        assertThat(e.value()).isEqualTo(value.getBytes(StandardCharsets.UTF_8));
        assertThat(e.eventId()).isEqualTo(id);
        assertThat(e.partition()).isEqualTo(transport.partition(2));
        assertThat(e.brokerMillis()).isEqualTo(1_765_533_882_123L);
        assertThat(e.postcode()).isEqualTo("SW19");
        assertThat(e.timestamp()).isEqualTo(1_765_533_882L);
        assertThat(e.valid()).isTrue();
        assertThat(e.toString()).doesNotContain(id).doesNotContain("SW19");
    }
}
