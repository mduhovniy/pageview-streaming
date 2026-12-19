package io.pageview.generator.stream;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** The generator's synthetic postcodes, most popular first. */
final class PostcodeCatalogue {

    private static final List<String> RANKED = load();

    private PostcodeCatalogue() {
    }

    /** Squaring a uniform draw favours the first few entries. */
    static String skewedPostcode(double draw) {
        return RANKED.get((int) (draw * draw * RANKED.size()));
    }

    private static List<String> load() {
        var resource = PostcodeCatalogue.class.getResourceAsStream("postcodes.txt");
        if (resource == null) {
            throw new IllegalStateException("Missing postcodes.txt");
        }
        try (var reader = new BufferedReader(new InputStreamReader(resource, StandardCharsets.UTF_8))) {
            var codes = reader.lines().map(String::strip).filter(line -> !line.isEmpty() && !line.startsWith("#")).toList();
            if (codes.isEmpty() || codes.stream().distinct().count() != codes.size()) {
                throw new IllegalStateException("Expected a nonempty list of unique postcodes");
            }
            return codes;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
