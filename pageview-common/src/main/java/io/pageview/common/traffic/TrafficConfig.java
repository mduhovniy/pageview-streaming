package io.pageview.common.traffic;

import io.pageview.common.Settings;

import java.io.Serializable;
import java.math.BigDecimal;

/** Traffic settings for the generator. A percentage of 0.1 means one visit in a thousand. */
public record TrafficConfig(int tps, double latePercent, int lateDelayMinutes, double duplicatePercent, long seed)
        implements Serializable {

    /** One provisioned Kinesis shard accepts up to 1,000 records per second. */
    public static final int MAX_TPS = 1000;
    public static final int MAX_DELAY_MINUTES = 30;
    /** Largest expected delayed queue: deliveries per second × late share × delay. */
    public static final long MAX_PENDING_DELAYED = 20_000;

    public TrafficConfig {
        if (tps < 1 || tps > MAX_TPS) {
            throw new IllegalArgumentException("TPS must be a whole number from 1 to " + MAX_TPS + ", got " + tps);
        }
        checkPercent("LATE_PERCENT", latePercent);
        checkPercent("DUPLICATE_PERCENT", duplicatePercent);
        if (lateDelayMinutes < 1 || lateDelayMinutes > MAX_DELAY_MINUTES) {
            throw new IllegalArgumentException("LATE_DELAY_MINUTES must be a whole number from 1 to "
                    + MAX_DELAY_MINUTES + ", got " + lateDelayMinutes);
        }
        long pendingEstimate = pending(tps, latePercent, lateDelayMinutes, duplicatePercent);
        if (pendingEstimate > MAX_PENDING_DELAYED) {
            throw new IllegalArgumentException("These traffic settings would hold about "
                    + pendingEstimate + " delayed visits, above the tested " + MAX_PENDING_DELAYED);
        }
    }

    public static TrafficConfig from(Settings s) {
        return new TrafficConfig(
                wholeNumber(s.get("tps", "1"), "TPS"),
                percent(s.get("late.percent", "0.1"), "LATE_PERCENT"),
                wholeNumber(s.get("late.delay.minutes", "2"), "LATE_DELAY_MINUTES"),
                percent(s.get("duplicate.percent", "0.1"), "DUPLICATE_PERCENT"),
                s.getLong("seed", 1));
    }

    private static long pending(int tps, double latePercent, int delayMinutes, double duplicatePercent) {
        BigDecimal lateShare = BigDecimal.valueOf(latePercent).movePointLeft(2);
        BigDecimal copies = BigDecimal.ONE.add(BigDecimal.valueOf(duplicatePercent).movePointLeft(2));
        return BigDecimal.valueOf(tps * delayMinutes * 60L).multiply(lateShare).multiply(copies)
                .setScale(0, java.math.RoundingMode.CEILING).longValueExact();
    }

    private static int wholeNumber(String raw, String name) {
        if (raw == null || !raw.strip().matches("\\d{1,6}")) {
            throw new IllegalArgumentException(name + " must be a whole number, got " + raw);
        }
        return Integer.parseInt(raw.strip());
    }

    private static double percent(String raw, String name) {
        BigDecimal v;
        try {
            v = new BigDecimal(raw.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a number from 0 to 100, got " + raw);
        }
        if (v.scale() > 3) {
            throw new IllegalArgumentException(name + " allows at most three decimals, got " + raw);
        }
        return v.doubleValue();
    }

    private static void checkPercent(String name, double v) {
        if (!Double.isFinite(v) || v < 0 || v > 100) {
            throw new IllegalArgumentException(name + " must be from 0 to 100, got " + v);
        }
    }
}
