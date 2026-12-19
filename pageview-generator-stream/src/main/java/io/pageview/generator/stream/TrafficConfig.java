package io.pageview.generator.stream;

import io.pageview.common.Settings;

import java.io.Serializable;
import java.math.BigDecimal;

/** A percentage of 0.1 means one visit in a thousand. Limits match Terraform. */
record TrafficConfig(int tps, double latePercent, int lateDelayMinutes, double duplicatePercent, long seed)
        implements Serializable {
    TrafficConfig {
        if (tps < 1 || tps > 3000) {
            throw new IllegalArgumentException("TPS must be from 1 to 3000");
        }
        if (lateDelayMinutes < 1 || lateDelayMinutes > 30) {
            throw new IllegalArgumentException("LATE_DELAY_MINUTES must be from 1 to 30");
        }
        checkPercent("LATE_PERCENT", latePercent);
        checkPercent("DUPLICATE_PERCENT", duplicatePercent);

        double delayed = tps * lateDelayMinutes * 60 * (latePercent / 100) * (1 + duplicatePercent / 100);
        if (delayed > 20_000) {
            throw new IllegalArgumentException("Reduce the rate or delay to stay within 20,000 expected delayed visits");
        }
    }

    static TrafficConfig from(Settings s) {
        return new TrafficConfig(s.getInt("tps", 1), s.getDouble("late.percent", 0.1),
                s.getInt("late.delay.minutes", 2), s.getDouble("duplicate.percent", 0.1), s.getLong("seed", 1));
    }

    private static void checkPercent(String name, double value) {
        if (!Double.isFinite(value) || value < 0 || value > 100 || BigDecimal.valueOf(value).scale() > 3) {
            throw new IllegalArgumentException(name + " must be from 0 to 100 with at most three decimal places");
        }
    }
}
