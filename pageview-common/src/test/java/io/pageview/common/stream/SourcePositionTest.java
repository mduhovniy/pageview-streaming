package io.pageview.common.stream;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SourcePositionTest {

    private static final String SHARD = SourcePosition.kinesisStream("s", "shardId-000000000000");

    @Test
    void comparesNumericallyBeyondLongAndNotLexically() {
        SourcePosition lexicallyLarger = new SourcePosition(SHARD, "9".repeat(56));
        SourcePosition numericallyLarger = new SourcePosition(SHARD, "1" + "0".repeat(56));
        assertThat(numericallyLarger.isAfter(lexicallyLarger)).isTrue();
        assertThat("9".repeat(56).compareTo("1" + "0".repeat(56))).isPositive();
        assertThat(new SourcePosition(SHARD, "49590338271490256608559692538361571095921575989136588898")
                .compareTo(new SourcePosition(SHARD, "49590338271490256608559692538361571095921575989136588898"))).isZero();
    }

    @Test
    void rejectsCrossStreamComparisonsAndNonCanonicalSequences() {
        SourcePosition kafka = SourcePosition.kafka("pageviews", 0, 5);
        assertThatThrownBy(() -> kafka.compareTo(new SourcePosition(SHARD, "5")))
                .isInstanceOf(SourcePosition.CrossStreamException.class);
        assertThatThrownBy(() -> kafka.compareTo(SourcePosition.kafka("pageviews", 1, 5)))
                .isInstanceOf(SourcePosition.CrossStreamException.class);
        for (String bad : new String[]{"-1", "007", "1e5", "", " 1", "12a"}) {
            assertThatThrownBy(() -> new SourcePosition(SHARD, bad)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
