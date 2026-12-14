package io.pageview.common.traffic;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.regex.Pattern;

/** A bounded catalogue of synthetic UK postcodes, one per curated district. */
public final class PostcodeCatalogue {

    private static final Pattern OUTWARD = Pattern.compile("[A-PR-UWYZ][A-HK-Y]?[0-9]{1,2}");
    private static final String UNIT_LETTERS = "ABDEFGHJLNPQRSTUWXYZ";
    private static final PostcodeCatalogue DEFAULT = load("postcode-districts.txt");

    private final List<String> ranked;
    private final Set<String> postcodes;

    private PostcodeCatalogue(List<String> districts) {
        // Rank the original districts so adding the inward code preserves popularity and replay order.
        List<String> r = new ArrayList<>(districts);
        r.sort(java.util.Comparator.comparingLong((String d) -> SyntheticTraffic.mix(d.hashCode(), 0x9E3779B97F4A7C15L))
                .thenComparing(d -> d));
        this.ranked = r.stream().map(PostcodeCatalogue::examplePostcode).toList();
        this.postcodes = Set.copyOf(ranked);
    }

    private static String examplePostcode(String district) {
        var random = new SplittableRandom(district.hashCode());
        return district + " " + random.nextInt(10)
                + UNIT_LETTERS.charAt(random.nextInt(UNIT_LETTERS.length()))
                + UNIT_LETTERS.charAt(random.nextInt(UNIT_LETTERS.length()));
    }

    public Set<String> postcodes() {
        return postcodes;
    }

    public static PostcodeCatalogue standard() {
        return DEFAULT;
    }

    private static PostcodeCatalogue load(String resource) {
        try (InputStream in = PostcodeCatalogue.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("missing catalogue resource " + resource);
            }
            Set<String> seen = new LinkedHashSet<>();
            try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    line = line.strip();
                    if (line.isEmpty() || line.startsWith("#")) {
                        continue;
                    }
                    if (!OUTWARD.matcher(line).matches() || !seen.add(line)) {
                        throw new IllegalStateException("invalid or repeated catalogue entry " + line);
                    }
                }
            }
            return new PostcodeCatalogue(new ArrayList<>(seen));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A uniform draw in [0, 1) gives a few busy postcodes and a long tail. */
    public String skewedPostcode(double u) {
        int idx = (int) Math.floor(u * u * ranked.size());
        return ranked.get(Math.min(idx, ranked.size() - 1));
    }
}
