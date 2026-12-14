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
    void eachDistrictHasOneFullPostcodeAndInwardCodesVary() {
        assertThat(c.postcodes()).hasSize(269)
                .allMatch(p -> p.matches("[A-PR-UWYZ][A-HK-Y]?[0-9]{1,2} [0-9][ABDEFGHJLNPQRSTUWXYZ]{2}"));
        assertThat(c.postcodes()).extracting(p -> p.split(" ")[0])
                .doesNotHaveDuplicates().contains("EC2", "SW19", "EH4");
        assertThat(c.postcodes().stream().map(p -> p.split(" ")[1]).distinct().count()).isGreaterThan(200);
    }

    @Test
    void skewedSamplingIsValidAndVaried() {
        Random r = new Random(7);
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 20_000; i++) {
            seen.add(c.skewedPostcode(r.nextDouble()));
        }
        assertThat(c.postcodes()).containsAll(seen);
        assertThat(seen).hasSizeGreaterThan(200);
    }

    @Test
    void busiestPostcodesSpanSeveralAreas() {
        Random r = new Random(11);
        java.util.Map<String, Integer> counts = new java.util.HashMap<>();
        for (int i = 0; i < 50_000; i++) {
            counts.merge(c.skewedPostcode(r.nextDouble()), 1, Integer::sum);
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
