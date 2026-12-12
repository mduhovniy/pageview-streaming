package io.pageview.common;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class OutputLayoutTest {

    private static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    @Test
    void rawKeyUsesBrokerArrivalHour() {
        assertThat(OutputLayout.rawHourKey(t("2026-12-12T10:59:59.999Z"))).isEqualTo("raw/year=2026/day=12-12/hour-10.ndjson");
        assertThat(OutputLayout.rawHourKey(t("2026-12-12T11:00:00Z"))).isEqualTo("raw/year=2026/day=12-12/hour-11.ndjson");
        assertThat(OutputLayout.rawHourKey(t("2027-01-03T04:05:06Z"))).isEqualTo("raw/year=2027/day=01-03/hour-04.ndjson");
    }

    @Test
    void aggKeyUsesEventMinute() {
        assertThat(OutputLayout.aggMinuteKey(t("2026-12-12T10:04:00Z")))
                .isEqualTo("agg/year=2026/day=12-12/hour=10/minute-04.ndjson");
    }

    @Test
    void minuteIsHalfOpen() {
        assertThat(OutputLayout.minuteStart(t("2026-12-12T10:04:59.999Z"))).isEqualTo(t("2026-12-12T10:04:00Z"));
        assertThat(OutputLayout.minuteStart(t("2026-12-12T10:05:00Z"))).isEqualTo(t("2026-12-12T10:05:00Z"));
    }

    @Test
    void isoSecondsIsUtcWithZ() {
        assertThat(OutputLayout.isoSeconds(t("2026-12-12T10:04:00Z"))).isEqualTo("2026-12-12T10:04:00Z");
    }
}
