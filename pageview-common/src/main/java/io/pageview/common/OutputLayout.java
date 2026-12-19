package io.pageview.common;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Sortable UTC prefixes written by the Flink file sinks and read by monitoring. Parts are only ever added; a
 * committed file is never reopened.
 *
 * <pre>
 * raw/date=2026-12-16/hour=11/partition=kafka-0/part-&lt;uid&gt;-&lt;n&gt;.parquet           UTC event hour
 * raw/invalid/date=2026-12-16/hour=11/partition=kafka-0/part-&lt;uid&gt;-&lt;n&gt;.parquet   UTC broker hour
 * agg/date=2026-12-16/hour=11/minute=59/part-&lt;uid&gt;-&lt;n&gt;.ndjson                  UTC event minute
 * </pre>
 */
public final class OutputLayout {

    public static final String RAW_PREFIX = "raw/";
    public static final String INVALID_PREFIX = "raw/invalid/";
    public static final String AGG_PREFIX = "agg/";
    public static final String PART_PREFIX = "part";
    public static final String RAW_SUFFIX = ".parquet";
    public static final String AGG_SUFFIX = ".ndjson";

    public static final long MINUTE_MS = 60_000L;
    public static final long HOUR_MS = 3_600_000L;

    private static final Pattern RAW_PART = Pattern.compile(
            "raw/date=\\d{4}-\\d{2}-\\d{2}/hour=\\d{2}/partition=[^/]+/part-[^/]+\\.parquet");
    private static final Pattern AGG_PART = Pattern.compile(
            "agg/date=(\\d{4}-\\d{2}-\\d{2})/hour=(\\d{2})/minute=(\\d{2})/part-[^/]+\\.ndjson");

    private OutputLayout() {
    }

    public static long minuteStart(long epochMillis) {
        return Math.floorDiv(epochMillis, MINUTE_MS) * MINUTE_MS;
    }

    public static long hourStart(long epochMillis) {
        return Math.floorDiv(epochMillis, HOUR_MS) * HOUR_MS;
    }

    /** Bucket of a valid visit: its UTC event hour and source partition. */
    public static String rawBucket(long eventMillis, String partition) {
        return rawHourPrefix(eventMillis) + "partition=" + partition;
    }

    /** Bucket of a malformed or unrouteable delivery: its UTC broker hour and source partition. */
    public static String invalidBucket(long brokerMillis, String partition) {
        return INVALID_PREFIX + hourPath(brokerMillis) + "partition=" + partition;
    }

    /** Bucket of one aggregate minute, by its UTC window start. */
    public static String aggBucket(long minuteStartMillis) {
        return aggHourPrefix(minuteStartMillis) + String.format(Locale.ROOT, "minute=%02d", utc(minuteStartMillis).getMinute());
    }

    /** Lists every source partition of one raw event hour. */
    public static String rawHourPrefix(long epochMillis) {
        return RAW_PREFIX + hourPath(epochMillis);
    }

    /** Lists every minute of one aggregate hour. */
    public static String aggHourPrefix(long epochMillis) {
        return AGG_PREFIX + hourPath(epochMillis);
    }

    /** A finished raw data part. In-progress, hidden and temporary recovery objects never match. */
    public static boolean isRawPart(String key) {
        return RAW_PART.matcher(key).matches();
    }

    /** A finished aggregate part. In-progress, hidden and temporary recovery objects never match. */
    public static boolean isAggPart(String key) {
        return AGG_PART.matcher(key).matches();
    }

    /** UTC window start of a finished aggregate part, or -1 for any other key. */
    public static long aggPartMinute(String key) {
        var m = AGG_PART.matcher(key);
        if (!m.matches()) {
            return -1;
        }
        return Instant.parse(m.group(1) + "T" + m.group(2) + ":" + m.group(3) + ":00Z").toEpochMilli();
    }

    /** ISO-8601 UTC instant at second precision, for example {@code 2026-12-12T10:04:00Z}. */
    public static String isoSeconds(long epochMillis) {
        return Instant.ofEpochMilli(epochMillis - Math.floorMod(epochMillis, 1000L)).toString();
    }

    private static String hourPath(long epochMillis) {
        ZonedDateTime t = utc(epochMillis);
        return String.format(Locale.ROOT, "date=%04d-%02d-%02d/hour=%02d/",
                t.getYear(), t.getMonthValue(), t.getDayOfMonth(), t.getHour());
    }

    private static ZonedDateTime utc(long epochMillis) {
        return Instant.ofEpochMilli(epochMillis).atZone(ZoneOffset.UTC);
    }
}
