package io.pageview.agg;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class MinutePublisherTest {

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
}
