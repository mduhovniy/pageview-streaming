package io.pageview.monitoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.OutputLayout;
import io.pageview.monitoring.store.InMemoryObjectStore;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Finished parts in the same layout and formats the Flink jobs commit. */
public final class Fixtures {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final AtomicInteger PARTS = new AtomicInteger();

    private Fixtures() {
    }

    public static String visit(long user, String postcode, long minuteMillis, int second) {
        return "{\"user_id\":" + user + ",\"postcode\":\"" + postcode
                + "\",\"webpage\":\"www.website.com/index.html\",\"timestamp\":" + (minuteMillis / 1000 + second) + "}";
    }

    /** One raw Parquet part with these original payloads, in the event hour of the first one. Returns its key. */
    public static String raw(InMemoryObjectStore store, String partition, String... payloads) throws Exception {
        long first = JSON.readTree(payloads[0]).path("timestamp").asLong() * 1000;
        String key = OutputLayout.rawBucket(first, partition) + "/part-" + PARTS.incrementAndGet() + "-0.parquet";
        store.put(key, parquet(List.of(payloads)));
        return key;
    }

    static byte[] parquet(List<String> payloads) throws Exception {
        var file = Files.createTempFile("fixture", ".parquet");
        Files.delete(file);
        try (var duck = DriverManager.getConnection("jdbc:duckdb:"); var st = duck.createStatement()) {
            st.execute("CREATE TABLE t (original BLOB NOT NULL, postcode VARCHAR, \"timestamp\" BIGINT)");
            try (var insert = duck.prepareStatement("INSERT INTO t VALUES (?, ?, ?)")) {
                for (String payload : payloads) {
                    var node = JSON.readTree(payload);
                    insert.setBytes(1, payload.getBytes(StandardCharsets.UTF_8));
                    insert.setString(2, node.path("postcode").asText());
                    insert.setLong(3, node.path("timestamp").asLong());
                    insert.execute();
                }
            }
            st.execute("COPY t TO '" + file + "' (FORMAT parquet, COMPRESSION zstd)");
        }
        try {
            return Files.readAllBytes(file);
        } finally {
            Files.delete(file);
        }
    }

    /** One aggregate NDJSON part for the minute, rows sorted by postcode. Returns its key. */
    public static String agg(InMemoryObjectStore store, long minute, Map<String, Integer> counts) {
        StringBuilder b = new StringBuilder();
        new TreeMap<>(counts).forEach((postcode, n) -> b.append("{\"postcode\":\"").append(postcode)
                .append("\",\"window_start\":\"").append(OutputLayout.isoSeconds(minute))
                .append("\",\"pageviews\":").append(n).append("}\n"));
        String key = OutputLayout.aggBucket(minute) + "/part-" + PARTS.incrementAndGet() + "-0.ndjson";
        store.put(key, b.toString().getBytes(StandardCharsets.UTF_8));
        return key;
    }
}
