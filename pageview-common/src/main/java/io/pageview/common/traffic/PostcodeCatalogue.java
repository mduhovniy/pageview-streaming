package io.pageview.common.traffic;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The seeded catalogue of UK postcode districts used for synthetic traffic. A candidate is normalised (case and
 * spaces), reduced to its outward code, checked against the district shape and then against catalogue membership.
 * The shape check alone cannot prove that a district is allocated.
 */
public final class PostcodeCatalogue {

    /** Outward code: one or two letters, one digit, then an optional digit or letter. */
    static final Pattern OUTWARD = Pattern.compile("[A-Z]{1,2}[0-9][0-9A-Z]?");
    /** Inward code of a full postcode: one digit and two letters. */
    static final Pattern FULL = Pattern.compile("([A-Z]{1,2}[0-9][0-9A-Z]?)([0-9][A-Z]{2})");

    private static final PostcodeCatalogue DEFAULT = load("postcode-districts.txt");

    private final List<String> districts;
    private final Set<String> members;
    /** Popularity order for {@link #skewed}: a fixed scramble of the file order, so busy districts span regions. */
    private final List<String> ranked;

    private PostcodeCatalogue(List<String> districts) {
        this.districts = List.copyOf(districts);
        this.members = Set.copyOf(districts);
        List<String> r = new ArrayList<>(districts);
        r.sort(java.util.Comparator.comparingLong((String d) -> SyntheticTraffic.mix(d.hashCode(), 0x9E3779B97F4A7C15L))
                .thenComparing(d -> d));
        this.ranked = List.copyOf(r);
    }

    public static PostcodeCatalogue standard() {
        return DEFAULT;
    }

    static PostcodeCatalogue load(String resource) {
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

    public List<String> districts() {
        return Collections.unmodifiableList(districts);
    }

    public int size() {
        return districts.size();
    }

    public boolean contains(String district) {
        return members.contains(district);
    }

    /**
     * Normalises a full postcode or an outward code to a catalogue district: {@code " sw19 1aa"} → {@code SW19},
     * {@code "EC2A 1NT"} → {@code EC2}. Empty when the shape is wrong or the district is not in the catalogue.
     */
    public Optional<String> district(String candidate) {
        if (candidate == null) {
            return Optional.empty();
        }
        String compact = candidate.replaceAll("\\s+", "").toUpperCase(Locale.ROOT);
        var full = FULL.matcher(compact);
        String outward = full.matches() ? full.group(1) : compact;
        if (!OUTWARD.matcher(outward).matches()) {
            return Optional.empty();
        }
        if (members.contains(outward)) {
            return Optional.of(outward);
        }
        // Subdivided London districts (EC2A, SW1A, W1T) are listed by their parent district.
        char last = outward.charAt(outward.length() - 1);
        if (Character.isLetter(last)) {
            String parent = outward.substring(0, outward.length() - 1);
            if (members.contains(parent)) {
                return Optional.of(parent);
            }
        }
        return Optional.empty();
    }

    /** Skewed choice: a few dense districts get most traffic. {@code u} is uniform in [0, 1). */
    public String skewed(double u) {
        int idx = (int) Math.floor(u * u * ranked.size());
        return ranked.get(Math.min(idx, ranked.size() - 1));
    }
}
