package io.pageview.common;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class OutputLayoutTest {

    private static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    @Test
    void onlyFinishedPartsMatch() {
        assertThat(OutputLayout.isRawPart("raw/date=2026-12-16/hour=11/partition=kafka-0/part-1f2e-0.parquet")).isTrue();
        assertThat(OutputLayout.isRawPart("raw/date=2026-12-16/hour=11/partition=kafka-0/.part-1f2e-0.inprogress.7a")).isFalse();
        assertThat(OutputLayout.isRawPart("raw/date=2026-12-16/hour=11/partition=kafka-0/part-1f2e-0.parquet_tmp_9")).isFalse();
        assertThat(OutputLayout.isRawPart("raw/invalid/date=2026-12-16/hour=11/partition=kafka-0/part-1f2e-0.parquet")).isFalse();
        String agg = "agg/date=2026-12-16/hour=11/minute=59/part-77ab-3.ndjson";
        assertThat(OutputLayout.isAggPart(agg)).isTrue();
        assertThat(OutputLayout.aggPartMinute(agg)).isEqualTo(t("2026-12-16T11:59:00Z"));
        assertThat(OutputLayout.aggPartMinute("agg/date=2026-12-16/hour=11/minute=59/.part-77ab-3.ndjson")).isEqualTo(-1);
    }
}
