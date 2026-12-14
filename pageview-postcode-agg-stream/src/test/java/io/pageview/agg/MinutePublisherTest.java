package io.pageview.agg;

import io.pageview.common.store.InMemoryObjectStore;
import io.pageview.common.store.ObjectStoreSpec;
import io.pageview.common.traffic.PostcodeCatalogue;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class MinutePublisherTest {

    @Test
    void aConflictKeepsTheOriginalAndEmitsNoSuccess() throws Exception {
        String store = "publish-" + java.util.UUID.randomUUID();
        var publisher = new MinutePublisher(ObjectStoreSpec.of("memory://" + store));
        var original = new MinuteResult(0, 65_000, new String[]{"SW19"}, new long[]{1});
        var changed = new MinuteResult(0, 65_000, new String[]{"SW19"}, new long[]{2});
        try (var h = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(publisher))) {
            h.open();
            h.processElement(original, 0);
            h.processElement(original, 0);
            h.processElement(changed, 0);
            String key = "agg/year=1970/day=01-01/hour=00/minute-00.ndjson";
            assertThat(h.extractOutputValues()).containsExactly(key, key);
            var objects = InMemoryObjectStore.named(store);
            assertThat(objects.writeCount()).isOne();
            assertThat(objects.get(key).orElseThrow().body()).isEqualTo(MinutePublisher.render(original));
        } finally {
            InMemoryObjectStore.drop(store);
        }
    }

    @Test
    void rendersExactlyTheThreeRequestedFieldsPerRow() {
        long m = Instant.parse("2026-12-12T10:04:00Z").toEpochMilli();
        byte[] body = MinutePublisher.render(new MinuteResult(m, m + 65_000, new String[]{"EC2", "SW19"}, new long[]{1, 3}));
        assertThat(new String(body, StandardCharsets.UTF_8)).isEqualTo(
                "{\"postcode\":\"EC2\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":1}\n"
                        + "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":3}\n");
    }

    @Test
    void escapesPostcodes() {
        byte[] body = MinutePublisher.render(new MinuteResult(0, 0, new String[]{"A\"B"}, new long[]{1}));
        assertThat(new String(body, StandardCharsets.UTF_8)).contains("\"A\\\"B\"");
    }

    @Test
    void metricsKeepFullGeneratedPostcodesAndLimitUnknownLabels() {
        for (String postcode : PostcodeCatalogue.standard().postcodes()) {
            assertThat(MinutePublisher.postcodeLabel(postcode)).isEqualTo(postcode);
        }
        assertThat(MinutePublisher.postcodeLabel("SW19")).isEqualTo("other");
        assertThat(MinutePublisher.postcodeLabel("ZZ9 9ZZ")).isEqualTo("other");
        assertThat(MinutePublisher.postcodeLabel("<script>")).isEqualTo("other");
    }
}
