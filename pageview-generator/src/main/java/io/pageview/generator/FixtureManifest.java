package io.pageview.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.pageview.common.OutputLayout;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The fixture ledger: what was sent, when Kafka actually appended it, and the outputs that follow.
 * The verifier compares S3 with this, so a fixture that crossed a boundary by accident is reported as a
 * timing miss instead of a wrong count.
 */
public final class FixtureManifest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public record Acked(FixturePlan.Delivery delivery, RecordMetadata metadata) {
    }

    private FixtureManifest() {
    }

    public static ObjectNode build(String runId, long seed, FixturePlan plan, List<Acked> acked) {
        long minute = plan.minuteStartMillis();
        long cutoff = plan.cutoffMillis();

        ObjectNode root = MAPPER.createObjectNode();
        root.put("run_id", runId);
        root.put("seed", seed);
        root.put("minute_start", OutputLayout.isoSeconds(minute));
        root.put("grace_seconds", plan.graceMillis() / 1000.0);
        root.put("cutoff", OutputLayout.isoSeconds(cutoff));

        ArrayNode deliveries = root.putArray("deliveries");
        Set<String> seenIds = new LinkedHashSet<>();
        Map<String, Long> live = new TreeMap<>();
        List<String> rawLines = new ArrayList<>();
        Set<String> rawKeys = new LinkedHashSet<>();
        boolean timingMiss = false;
        int late = 0;
        int duplicates = 0;

        for (Acked a : acked) {
            FixturePlan.Delivery d = a.delivery();
            long broker = a.metadata().timestamp();
            boolean firstOfId = seenIds.add(d.visit().eventId().toString());
            FixturePlan.Outcome observed;
            if (!firstOfId) {
                observed = FixturePlan.Outcome.DUPLICATE;
                duplicates++;
            } else if (broker < cutoff) {
                observed = FixturePlan.Outcome.COUNT;
                live.merge(d.visit().postcode(), 1L, Long::sum);
            } else {
                observed = FixturePlan.Outcome.LATE;
                late++;
            }
            if (firstOfId) {
                rawLines.add(d.visit().valueAsString());
                rawKeys.add(OutputLayout.rawHourKey(broker));
            }
            if (observed != d.designed()) {
                timingMiss = true;
            }
            ObjectNode n = deliveries.addObject();
            n.put("label", d.label());
            n.put("event_id", d.visit().eventId().toString());
            n.put("postcode", d.visit().postcode());
            n.put("event_time", OutputLayout.isoSeconds(d.visit().timestampSeconds() * 1000L));
            n.put("planned_send", OutputLayout.isoSeconds(d.sendAtMillis()));
            n.put("broker_timestamp_ms", broker);
            n.put("offset", a.metadata().offset());
            n.put("designed_outcome", d.designed().name());
            n.put("observed_outcome", observed.name());
            n.put("value", d.visit().valueAsString());
        }

        ObjectNode expected = root.putObject("expected");
        expected.put("business_deliveries", acked.size());
        expected.put("duplicates_per_consumer", duplicates);
        expected.put("late_visits", late);
        expected.put("raw_rows", rawLines.size());
        ArrayNode rk = expected.putArray("raw_keys");
        rawKeys.forEach(rk::add);
        ArrayNode rl = expected.putArray("raw_lines");
        rawLines.forEach(rl::add);
        expected.put("agg_key", OutputLayout.aggMinuteKey(minute));
        ArrayNode rows = expected.putArray("agg_rows");
        live.forEach((pc, n) -> {
            ObjectNode r = rows.addObject();
            r.put("postcode", pc);
            r.put("window_start", OutputLayout.isoSeconds(minute));
            r.put("pageviews", n);
        });
        root.put("timing_miss", timingMiss);
        return root;
    }

    public static byte[] toBytes(ObjectNode manifest) {
        try {
            return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(manifest);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
