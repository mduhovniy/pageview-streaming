package io.pageview.common.traffic;

import io.pageview.common.Settings;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TrafficConfigTest {

    private static TrafficConfig of(Map<String, String> env) {
        return TrafficConfig.from(Settings.of(env));
    }

    @Test
    void defaultsMatchTheWorkflowInputs() {
        TrafficConfig c = of(Map.of());
        assertThat(c.tps()).isEqualTo(1);
        assertThat(c.latePercent()).isEqualTo(0.1);
        assertThat(c.lateDelayMinutes()).isEqualTo(2);
        assertThat(c.duplicatePercent()).isEqualTo(0.1);
        // 1 TPS × 0.1% × 120 s ≈ 0.12 visits waiting at any time.
        assertThat(c.expectedPendingDelayed()).isEqualTo(1);
    }

    @Test
    void acceptsTheBoundaryChoices() {
        assertThat(of(Map.of("LATE_PERCENT", "0", "DUPLICATE_PERCENT", "0")).latePercent()).isZero();
        assertThat(of(Map.of("LATE_PERCENT", "100", "DUPLICATE_PERCENT", "100", "LATE_DELAY_MINUTES", "1"))
                .duplicatePercent()).isEqualTo(100);
        assertThat(of(Map.of("TPS", "50")).tps()).isEqualTo(50);
    }

    @Test
    void duplicateDeliveriesAlsoOccupyTheDelayedQueue() {
        var config = new TrafficConfig(10, 100, 2, 50, 1);
        assertThat(config.expectedPendingDelayed()).isEqualTo(1800);
    }

    @Test
    void rejectsValuesOutsideTheTestedEnvelope() {
        for (var bad : new Map[]{Map.of("TPS", "0"), Map.of("TPS", "1.5"), Map.of("TPS", "51"), Map.of("TPS", "-1"),
                Map.of("LATE_PERCENT", "100.1"), Map.of("LATE_PERCENT", "NaN"), Map.of("LATE_PERCENT", "-0.1"),
                Map.of("DUPLICATE_PERCENT", "Infinity"), Map.of("DUPLICATE_PERCENT", "0.0001"),
                Map.of("LATE_DELAY_MINUTES", "0"), Map.of("LATE_DELAY_MINUTES", "1.5"), Map.of("LATE_DELAY_MINUTES", "31"),
                Map.of("TPS", "50", "LATE_PERCENT", "100", "LATE_DELAY_MINUTES", "4", "DUPLICATE_PERCENT", "100"),
                Map.of("TPS", "50", "LATE_PERCENT", "100", "LATE_DELAY_MINUTES", "30")}) {
            @SuppressWarnings("unchecked") Map<String, String> env = bad;
            try {
                of(env);
                throw new AssertionError("accepted " + env);
            } catch (IllegalArgumentException expected) {
                // rejected as required
            }
        }
    }
}
