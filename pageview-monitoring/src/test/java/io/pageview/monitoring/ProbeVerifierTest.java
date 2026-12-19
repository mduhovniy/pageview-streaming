package io.pageview.monitoring;

import io.pageview.monitoring.store.InMemoryObjectStore;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ProbeVerifierTest {
    private static final long MINUTE = Instant.parse("2026-12-12T10:59:00Z").toEpochMilli();
    private static final Duration TIMEOUT = Duration.ofSeconds(420);
    private final MockProducer<byte[], byte[]> producer =
            new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    private long now = MINUTE;
    private final ProbeVerifier.Time time = new ProbeVerifier.Time() {
        public long now() { return now; }
        public void sleep(long millis) { now += millis; }
    };

    private class Store extends InMemoryObjectStore {
        int aggregateLists;
        int downloads;
        boolean slowList;
        boolean slowDownload;

        @Override
        public List<Listed> list(String prefix) {
            if (prefix.startsWith("agg/") && ++aggregateLists == 2 && slowList) {
                now = MINUTE + TIMEOUT.toMillis() + 1_000;
            }
            return super.list(prefix);
        }

        @Override
        public boolean download(String key, Path file) throws IOException {
            downloads++;
            if (aggregateLists == 2 && slowDownload) {
                now = MINUTE + TIMEOUT.toMillis();
            }
            return super.download(key, file);
        }
    }

    private final Store store = new Store();

    private boolean verify() throws Exception {
        Fixtures.agg(store, MINUTE, Map.of(ProbeVerifier.POSTCODE, 4, ProbeVerifier.CLOSING_POSTCODE, 3));
        String[] values = new String[5];
        for (int i = 1; i <= 5; i++) {
            long timestamp = MINUTE / 1000 + (i == 5 ? 30 : 10 + i);
            values[i - 1] = "{\"user_id\":" + i + ",\"postcode\":\"ZZ99 9ZZ\",\"webpage\":\"www.website.com/verify.html\",\"timestamp\":" + timestamp + "}";
        }
        Fixtures.raw(store, "kafka-0", values);
        return new ProbeVerifier(store, producer, "pageviews", 3, Duration.ofSeconds(5), time).verify(TIMEOUT);
    }

    @Test
    void checksFourLiveAndFiveArchivedAcrossAnHourBoundary() throws Exception {
        assertThat(verify()).isTrue();
        var sent = producer.history();
        assertThat(sent).hasSize(9);
        assertThat(sent.get(1).key()).isEqualTo(sent.get(0).key());
        assertThat(sent.subList(5, 8)).extracting(r -> r.partition()).containsExactly(0, 1, 2);
        assertThat(new String(sent.get(5).value(), StandardCharsets.UTF_8)).contains(ProbeVerifier.CLOSING_POSTCODE);
        assertThat(store.downloads).isEqualTo(3);
    }

    @Test
    void slowFinalListingCannotStartAnotherDownload() throws Exception {
        store.slowList = true;
        assertThat(verify()).isFalse();
        assertThat(store.downloads).isEqualTo(2);
    }

    @Test
    void aDownloadFinishingAtTheDeadlineCannotPass() throws Exception {
        store.slowDownload = true;
        assertThat(verify()).isFalse();
        assertThat(store.downloads).isEqualTo(3);
    }
}
