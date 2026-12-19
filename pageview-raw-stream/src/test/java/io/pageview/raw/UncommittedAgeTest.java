package io.pageview.raw;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class UncommittedAgeTest {

    @Test
    void trafficWithoutAnyCommitKeepsGrowing() {
        var age = new UncommittedAge();
        for (long t = 1_000; t <= 182_000; t += 1_000) {
            age.record(t);
            if (t % 60_000 == 0) {
                age.snapshot(t / 60_000); // checkpoints are taken but never complete
            }
        }
        assertThat(age.millis(182_000)).isEqualTo(181_000);
    }

    @Test
    void aCommitClearsOnlyRecordsItCovers() {
        var age = new UncommittedAge();
        age.record(1_000);
        age.snapshot(1);
        age.record(61_000);
        age.snapshot(2);
        age.record(121_000);
        assertThat(age.millis(122_000)).isEqualTo(121_000);
        age.committed(1);
        assertThat(age.millis(122_000)).isEqualTo(61_000);
        age.committed(2); // also covers an aborted or skipped notification for 1
        assertThat(age.millis(122_000)).isEqualTo(1_000);
        age.snapshot(3);
        age.committed(3);
        assertThat(age.millis(500_000)).isZero();
    }
}
