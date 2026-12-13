package io.pageview.common.traffic;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class PostcodeCatalogueTest {

    private final PostcodeCatalogue c = PostcodeCatalogue.standard();

    @Test
    void broadCatalogueKeepsTheFixtureDistricts() {
        assertThat(c.size()).isGreaterThan(250);
        assertThat(c.contains("EC2")).isTrue();
        assertThat(c.contains("SW19")).isTrue();
        assertThat(c.districts()).allMatch(d -> PostcodeCatalogue.OUTWARD.matcher(d).matches());
    }

    @Test
    void normalisesCaseSpacesAndFullPostcodes() {
        assertThat(c.district(" sw19 1aa")).contains("SW19");
        assertThat(c.district("EC2A 1NT")).contains("EC2");
        assertThat(c.district("ec2a1nt")).contains("EC2");
        assertThat(c.district("M1")).contains("M1");
    }

    @Test
    void shapeAloneIsNotEnough() {
        assertThat(c.district("ZZ9 9ZZ")).isEmpty();   // valid shape, not allocated in the catalogue
        assertThat(c.district("E19")).isEmpty();       // shape-valid, never allocated
        assertThat(c.district("SW19 1AA X")).isEmpty();
        assertThat(c.district("12AB")).isEmpty();
        assertThat(c.district(null)).isEmpty();
    }

    @Test
    void skewedSamplingIsValidAndVaried() {
        Random r = new Random(7);
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 20_000; i++) {
            String d = c.skewed(r.nextDouble());
            assertThat(c.district(d)).contains(d);
            seen.add(d);
        }
        assertThat(seen.size()).isGreaterThan(200);
    }

    @Test
    void busiestDistrictsSpanSeveralAreas() {
        Random r = new Random(11);
        java.util.Map<String, Integer> counts = new java.util.HashMap<>();
        for (int i = 0; i < 50_000; i++) {
            counts.merge(c.skewed(r.nextDouble()), 1, Integer::sum);
        }
        List<String> top = counts.entrySet().stream()
                .sorted(java.util.Map.Entry.<String, Integer>comparingByValue().reversed())
                .limit(10).map(java.util.Map.Entry::getKey).toList();
        // Postcode area: the leading letters of the district.
        long areas = top.stream().map(d -> d.replaceAll("[0-9].*", "")).distinct().count();
        assertThat(areas).isGreaterThanOrEqualTo(5);
        // A clear leader, but no district dominates.
        assertThat(counts.get(top.get(0)) / 50_000.0).isBetween(0.02, 0.10);
    }
}
