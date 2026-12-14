package io.pageview.common.traffic;

import io.pageview.common.PageviewContract;
import io.pageview.common.PageviewParser;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SyntheticTrafficTest {

    private static SyntheticTraffic traffic(double late, double dup) {
        return new SyntheticTraffic(new TrafficConfig(1, late, 2, dup, 42), PostcodeCatalogue.standard());
    }

    @Test
    void sameSeedSaltAndIndexReproduceTheVisit() {
        var a = traffic(0.1, 0.1).plan(7, 1234);
        var b = traffic(0.1, 0.1).plan(7, 1234);
        assertThat(a).isEqualTo(b);
        assertThat(a.value(1_765_533_882L)).isEqualTo(b.value(1_765_533_882L));
        assertThat(PageviewContract.isUuid(a.eventId().toString())).isTrue();
        // A new run salt gives new ids for the same payload choices.
        var c = traffic(0.1, 0.1).plan(8, 1234);
        assertThat(c.eventId()).isNotEqualTo(a.eventId());
        assertThat(c.postcode()).isEqualTo(a.postcode());
    }

    @Test
    void emitsFullUkPostcodesWithOneSpaceBetweenOutwardAndInwardCodes() {
        SyntheticTraffic t = traffic(0, 0);
        Set<String> ids = new HashSet<>();
        for (long i = 0; i < 5_000; i++) {
            var p = t.plan(1, i);
            var parsed = PageviewParser.parse(p.value(1_765_533_882L));
            assertThat(parsed.valid()).isTrue();
            String postcode = parsed.pageview().postcode();
            assertThat(postcode).matches("[A-PR-UWYZ][A-HK-Y]?[0-9]{1,2} [0-9][ABDEFGHJLNPQRSTUWXYZ]{2}");
            assertThat(PostcodeCatalogue.standard().postcodes()).contains(postcode);
            assertThat(ids.add(p.eventId().toString())).isTrue();
        }
    }

    @Test
    void anomalyRatesFollowTheChoices() {
        int n = 200_000;
        int[] none = count(traffic(0, 0), n);
        int[] tenth = count(traffic(0.1, 0.1), n);
        int[] all = count(traffic(100, 100), n);
        assertThat(none).containsExactly(0, 0, 0);
        assertThat(tenth[0]).isBetween(140, 260);   // 200 expected
        assertThat(tenth[1]).isBetween(140, 260);
        assertThat(all).containsExactly(n, n, n);
    }

    /** late, duplicate, both. */
    private static int[] count(SyntheticTraffic t, int n) {
        int late = 0, dup = 0, both = 0;
        for (long i = 0; i < n; i++) {
            var p = t.plan(3, i);
            late += p.late() ? 1 : 0;
            dup += p.duplicate() ? 1 : 0;
            both += p.late() && p.duplicate() ? 1 : 0;
        }
        return new int[]{late, dup, both};
    }
}
