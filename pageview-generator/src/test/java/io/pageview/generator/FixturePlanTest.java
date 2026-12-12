package io.pageview.generator;

import io.pageview.common.OutputLayout;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class FixturePlanTest {

    private static long t(String iso) {
        return Instant.parse(iso).toEpochMilli();
    }

    @Test
    void visitBytesAreExactlyTheFourFieldContract() {
        Visit v = Visit.of(java.util.UUID.randomUUID(), 1234, "SW19", "www.website.com/index.html", 1611662684);
        assertThat(new String(v.value(), StandardCharsets.UTF_8))
                .isEqualTo("{\"user_id\":1234,\"postcode\":\"SW19\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":1611662684}");
    }

    @Test
    void duplicateKeepsIdAndBytesWhileRepeatVisitGetsNewId() {
        FixturePlan p = FixturePlan.plan(t("2026-12-12T10:04:10Z"), 5000, new VisitFactory(42));
        var d = p.deliveries();
        assertThat(d).extracting(FixturePlan.Delivery::label).containsExactly("A", "A", "B", "C", "D", "E");
        // A and its resend: the very same visit object, so same id and identical bytes.
        assertThat(d.get(1).visit()).isSameAs(d.get(0).visit());
        assertThat(d.get(1).duplicate()).isTrue();
        // B: identical payload bytes, different id.
        assertThat(d.get(2).visit().value()).isEqualTo(d.get(0).visit().value());
        assertThat(d.get(2).visit().eventId()).isNotEqualTo(d.get(0).visit().eventId());
    }

    @Test
    void designedOutcomesMatchTheInterviewTable() {
        FixturePlan p = FixturePlan.plan(t("2026-12-12T10:04:10Z"), 5000, new VisitFactory(1));
        assertThat(p.minuteStartMillis()).isEqualTo(t("2026-12-12T10:04:00Z"));
        assertThat(p.cutoffMillis()).isEqualTo(t("2026-12-12T10:05:05Z"));
        assertThat(p.deliveries()).extracting(FixturePlan.Delivery::designed).containsExactly(
                FixturePlan.Outcome.COUNT, FixturePlan.Outcome.DUPLICATE, FixturePlan.Outcome.COUNT,
                FixturePlan.Outcome.COUNT, FixturePlan.Outcome.COUNT, FixturePlan.Outcome.LATE);
        assertThat(p.deliveries().get(4).visit().timestampSeconds() * 1000).isEqualTo(t("2026-12-12T10:04:58Z"));
        assertThat(p.deliveries().get(4).sendAtMillis()).isEqualTo(t("2026-12-12T10:05:03Z"));
    }

    @Test
    void picksTheNextMinuteWhenLeadTimeIsShortAndSkipsMinute59() {
        assertThat(FixturePlan.plan(t("2026-12-12T10:04:40Z"), 5000, new VisitFactory(1)).minuteStartMillis())
                .isEqualTo(t("2026-12-12T10:05:00Z"));
        assertThat(FixturePlan.plan(t("2026-12-12T10:58:50Z"), 5000, new VisitFactory(1)).minuteStartMillis())
                .isEqualTo(t("2026-12-12T11:00:00Z"));
    }

    @Test
    void manifestExpectsFiveRawRowsAndTwoLiveRows() {
        FixturePlan p = FixturePlan.plan(t("2026-12-12T10:04:10Z"), 5000, new VisitFactory(7));
        List<FixtureManifest.Acked> acked = new ArrayList<>();
        long offset = 100;
        for (FixturePlan.Delivery d : p.deliveries()) {
            // Broker appends 20 ms after the planned send.
            acked.add(new FixtureManifest.Acked(d, new RecordMetadata(new TopicPartition("pageviews", 0), offset++, 0,
                    d.sendAtMillis() + 20, 0, d.visit().value().length)));
        }
        var m = FixtureManifest.build("run-1", 7, p, acked);
        assertThat(m.get("timing_miss").asBoolean()).isFalse();
        var e = m.get("expected");
        assertThat(e.get("business_deliveries").asInt()).isEqualTo(6);
        assertThat(e.get("raw_rows").asInt()).isEqualTo(5);
        assertThat(e.get("duplicates_per_consumer").asInt()).isEqualTo(1);
        assertThat(e.get("late_visits").asInt()).isEqualTo(1);
        assertThat(e.get("agg_key").asText()).isEqualTo(OutputLayout.aggMinuteKey(t("2026-12-12T10:04:00Z")));
        assertThat(e.get("raw_keys").get(0).asText()).isEqualTo("raw/year=2026/day=12-12/hour-10.ndjson");
        assertThat(e.get("agg_rows").toString()).isEqualTo(
                "[{\"postcode\":\"EC2\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":1},"
                        + "{\"postcode\":\"SW19\",\"window_start\":\"2026-12-12T10:04:00Z\",\"pageviews\":3}]");
    }

    @Test
    void manifestReportsATimingMissWhenTheBrokerCrossedTheCutoff() {
        FixturePlan p = FixturePlan.plan(t("2026-12-12T10:04:10Z"), 5000, new VisitFactory(7));
        List<FixtureManifest.Acked> acked = new ArrayList<>();
        long offset = 0;
        for (FixturePlan.Delivery d : p.deliveries()) {
            long lag = "D".equals(d.label()) ? 2_500 : 0; // D appended at 10:05:05.5, after the cutoff
            acked.add(new FixtureManifest.Acked(d, new RecordMetadata(new TopicPartition("pageviews", 0), offset++, 0,
                    d.sendAtMillis() + lag, 0, 0)));
        }
        var m = FixtureManifest.build("run-2", 7, p, acked);
        assertThat(m.get("timing_miss").asBoolean()).isTrue();
        assertThat(m.at("/expected/late_visits").asInt()).isEqualTo(2);
    }

    @Test
    void liveFactoryIsReproducibleForPayloadsButNotIds() {
        Visit a = new VisitFactory(99).next(1_765_533_882L);
        Visit b = new VisitFactory(99).next(1_765_533_882L);
        assertThat(a.value()).isEqualTo(b.value());
        assertThat(a.eventId()).isNotEqualTo(b.eventId());
    }
}
