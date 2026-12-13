package io.pageview.common;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Locale;

/**
 * Deterministic, sortable UTC object keys.
 *
 * <pre>
 * raw/year=2026/day=12-12/hour-10.ndjson
 * agg/year=2026/day=12-12/hour=10/minute-04.ndjson
 * </pre>
 */
public final class OutputLayout {

    public static final String RAW_PREFIX = "raw/";
    public static final String AGG_PREFIX = "agg/";
    public static final String FIXTURE_PREFIX = "fixtures/";

    public static final long MINUTE_MS = 60_000L;
    public static final long HOUR_MS = 3_600_000L;

    private OutputLayout() {
    }

    public static long minuteStart(long epochMillis) {
        return Math.floorDiv(epochMillis, MINUTE_MS) * MINUTE_MS;
    }

    public static long hourStart(long epochMillis) {
        return Math.floorDiv(epochMillis, HOUR_MS) * HOUR_MS;
    }

    /** Raw archive key for the UTC hour in which the record arrived on the stream. */
    public static String rawHourKey(long brokerMillis) {
        ZonedDateTime t = utc(brokerMillis);
        return String.format(Locale.ROOT, "%syear=%04d/day=%02d-%02d/hour-%02d.ndjson",
                RAW_PREFIX, t.getYear(), t.getMonthValue(), t.getDayOfMonth(), t.getHour());
    }

    /** Aggregate key for the UTC event minute. */
    public static String aggMinuteKey(long minuteStartMillis) {
        ZonedDateTime t = utc(minuteStartMillis);
        return String.format(Locale.ROOT, "%syear=%04d/day=%02d-%02d/hour=%02d/minute-%02d.ndjson",
                AGG_PREFIX, t.getYear(), t.getMonthValue(), t.getDayOfMonth(), t.getHour(), t.getMinute());
    }

    /** ISO-8601 UTC instant at second precision, for example {@code 2026-12-12T10:04:00Z}. */
    public static String isoSeconds(long epochMillis) {
        return Instant.ofEpochMilli(epochMillis - Math.floorMod(epochMillis, 1000L)).toString();
    }

    private static ZonedDateTime utc(long epochMillis) {
        return Instant.ofEpochMilli(epochMillis).atZone(ZoneOffset.UTC);
    }
}
