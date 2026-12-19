package io.pageview.agg;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.OutputLayout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/** One closed minute with one row per populated postcode, sorted once so the file is identical on replay. */
public record MinuteResult(long minuteStart, Map<String, Long> counts) {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public MinuteResult {
        counts = Collections.unmodifiableMap(new TreeMap<>(counts));
    }

    /** One JSON object per line, including a final line feed. */
    public byte[] ndjson() {
        String windowStart = OutputLayout.isoSeconds(minuteStart);
        var bytes = new ByteArrayOutputStream();
        try (var json = MAPPER.createGenerator(bytes)) {
            json.setRootValueSeparator(null);
            for (var row : counts.entrySet()) {
                json.writeStartObject();
                json.writeStringField("postcode", row.getKey());
                json.writeStringField("window_start", windowStart);
                json.writeNumberField("pageviews", row.getValue());
                json.writeEndObject();
                json.writeRaw('\n');
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }
}
