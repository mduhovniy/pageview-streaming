package io.pageview.monitoring;

import io.pageview.common.OutputLayout;
import io.pageview.monitoring.store.ObjectStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static io.pageview.common.OutputLayout.HOUR_MS;
import static io.pageview.common.OutputLayout.MINUTE_MS;

/**
 * Compares archived visits with final counts by event minute and postcode, one finished part at a time.
 *
 * <p>Each refresh lists the event hours that overlap the lookback, skips parts whose key and ETag are cached,
 * streams each new part to a temporary file, lets DuckDB count it and deletes the file. Raw Parquet parts are read
 * through their {@code timestamp} and {@code postcode} columns only. A budget bounds the bytes and time per refresh;
 * an incomplete refresh keeps its progress in the cache and reports {@code complete = false}.
 */
public final class DuckChecks implements AutoCloseable {

    public record Row(String postcode, long rawViews, long liveViews) {
        public long gap() {
            return rawViews - liveViews;
        }
    }

    /** No aggregate part and an aggregate part with no rows have different meanings. Two parts are a conflict. */
    public record Minute(long start, int aggParts, List<Row> rows) {
        public boolean published() {
            return aggParts > 0;
        }

        public boolean conflict() {
            return aggParts > 1;
        }

        public long rawViews() {
            return rows.stream().mapToLong(Row::rawViews).sum();
        }

        public long liveViews() {
            return rows.stream().mapToLong(Row::liveViews).sum();
        }
    }

    /** At least one new part is always read, so every refresh makes progress. */
    public record Budget(long maxBytes, Duration maxTime) {
        public static Budget unlimited() {
            return new Budget(Long.MAX_VALUE, Duration.ofDays(1));
        }
    }

    /** What a refresh read and what it cost. {@code newestRawPart} is the newest raw part's lastModified, or 0. */
    public record Result(List<Minute> minutes, boolean complete, int partsListed, int partsFetched, long bytesFetched,
                         long largestPart, long newestRawPart, boolean cacheSaved) {
    }

    private static final String RAW_SQL = """
            SELECT ("timestamp" // 60) * 60000, postcode, count(*)
            FROM read_parquet(%s)
            WHERE "timestamp" IS NOT NULL AND postcode IS NOT NULL
            GROUP BY ALL""";
    private static final String AGG_SQL = """
            SELECT epoch_ms(window_start::TIMESTAMPTZ), postcode, sum(pageviews)
            FROM read_ndjson(%s, columns={postcode:'VARCHAR', window_start:'VARCHAR', pageviews:'BIGINT'})
            GROUP BY ALL""";

    private final Path directory;
    private final Connection duck;
    private int fileNumber;

    public DuckChecks() throws IOException, SQLException {
        directory = Files.createTempDirectory("recount");
        duck = DriverManager.getConnection("jdbc:duckdb:");
        try (var statement = duck.createStatement()) {
            statement.execute("SET TimeZone = 'UTC'");
            statement.execute("SET autoinstall_known_extensions = false");
            statement.execute("SET autoload_known_extensions = false");
            statement.execute("SET temp_directory = " + quote(directory.resolve("spill")));
        }
    }

    /** Complete event minutes in the lookback, including visits whose raw parts were committed later. */
    public Result read(ObjectStore store, long now, int lookbackMinutes, Budget budget) throws IOException, SQLException {
        long until = OutputLayout.minuteStart(now);
        long from = until - lookbackMinutes * MINUTE_MS;
        long started = System.nanoTime();
        PartCounts cache = PartCounts.load(store);

        List<ObjectStore.Listed> raw = new ArrayList<>();
        List<ObjectStore.Listed> agg = new ArrayList<>();
        for (long hour = OutputLayout.hourStart(from); hour < until; hour += HOUR_MS) {
            store.list(OutputLayout.rawHourPrefix(hour)).stream().filter(o -> OutputLayout.isRawPart(o.key())).forEach(raw::add);
            store.list(OutputLayout.aggHourPrefix(hour)).stream().filter(o -> OutputLayout.isAggPart(o.key())).forEach(agg::add);
        }

        Map<Long, Map<String, Long>> rawCounts = new TreeMap<>();
        Map<Long, Map<String, Long>> liveCounts = new TreeMap<>();
        Map<Long, Integer> aggParts = new HashMap<>();
        var listed = new HashSet<String>();
        boolean complete = true;
        int fetched = 0;
        long bytes = 0;
        long largest = 0;
        long newestRaw = 0;
        for (var part : concat(agg, raw)) {
            listed.add(part.key());
            boolean isRaw = OutputLayout.isRawPart(part.key());
            if (isRaw) {
                newestRaw = Math.max(newestRaw, part.lastModified());
            } else {
                aggParts.merge(OutputLayout.aggPartMinute(part.key()), 1, Integer::sum);
            }
            PartCounts.Part counts = cache.get(part.key(), part.etag());
            if (counts == null) {
                boolean overBudget = fetched > 0 && (bytes + part.size() > budget.maxBytes()
                        || System.nanoTime() - started > budget.maxTime().toNanos());
                if (overBudget) {
                    complete = false;
                    continue;
                }
                Path file = directory.resolve("part-" + (++fileNumber));
                try {
                    if (!store.download(part.key(), file)) {
                        complete = false; // Keep the previous snapshot until the next listing.
                        continue;
                    }
                    counts = new PartCounts.Part(part.etag(), count(isRaw ? RAW_SQL : AGG_SQL, file));
                } finally {
                    Files.deleteIfExists(file);
                }
                cache.put(part.key(), counts);
                fetched++;
                bytes += part.size();
                largest = Math.max(largest, part.size());
            }
            merge(isRaw ? rawCounts : liveCounts, counts.counts());
        }
        cache.retainOnly(listed);
        boolean saved = cache.save(store);

        var minutes = new ArrayList<Minute>();
        for (long minute = from; minute < until; minute += MINUTE_MS) {
            var r = rawCounts.getOrDefault(minute, Map.of());
            var l = liveCounts.getOrDefault(minute, Map.of());
            var postcodes = new TreeSet<String>(r.keySet());
            postcodes.addAll(l.keySet());
            var rows = postcodes.stream().map(p -> new Row(p, r.getOrDefault(p, 0L), l.getOrDefault(p, 0L))).toList();
            minutes.add(new Minute(minute, aggParts.getOrDefault(minute, 0), rows));
        }
        return new Result(minutes, complete, listed.size(), fetched, bytes, largest, newestRaw, saved);
    }

    /** Aggregates first: they are small and decide which minutes are published. */
    private static List<ObjectStore.Listed> concat(List<ObjectStore.Listed> agg, List<ObjectStore.Listed> raw) {
        var all = new ArrayList<>(agg);
        // Newest raw parts first, so a bounded cold start fills the most recent minutes before older ones.
        raw.stream().sorted(Comparator.comparingLong(ObjectStore.Listed::lastModified).reversed()).forEach(all::add);
        return all;
    }

    private static void merge(Map<Long, Map<String, Long>> into, Map<Long, Map<String, Long>> counts) {
        counts.forEach((minute, byPostcode) -> {
            var target = into.computeIfAbsent(minute, m -> new HashMap<>());
            byPostcode.forEach((postcode, n) -> target.merge(postcode, n, Long::sum));
        });
    }

    /** Counts of one aggregate NDJSON part by minute and postcode. */
    Map<Long, Map<String, Long>> countAgg(Path ndjson) throws SQLException {
        return count(AGG_SQL, ndjson);
    }

    private Map<Long, Map<String, Long>> count(String sql, Path file) throws SQLException {
        Map<Long, Map<String, Long>> counts = new TreeMap<>();
        try (var statement = duck.createStatement(); var result = statement.executeQuery(sql.formatted(quote(file)))) {
            while (result.next()) {
                counts.computeIfAbsent(result.getLong(1), m -> new TreeMap<>()).put(result.getString(2), result.getLong(3));
            }
        }
        return counts;
    }

    /** The exact {@code original} bytes of every record for one postcode in a raw Parquet part. */
    List<byte[]> originals(Path parquet, String postcode) throws SQLException {
        var originals = new ArrayList<byte[]>();
        try (var statement = duck.prepareStatement("SELECT original FROM read_parquet(" + quote(parquet) + ") WHERE postcode = ?")) {
            statement.setString(1, postcode);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    originals.add(result.getBytes(1));
                }
            }
        }
        return originals;
    }

    /** A fresh path in this instance's temporary directory. */
    Path tempFile() {
        return directory.resolve("file-" + (++fileNumber));
    }

    private static String quote(Path file) {
        return "'" + file.toAbsolutePath().toString().replace("'", "''") + "'";
    }

    @Override
    public void close() throws IOException {
        try {
            duck.close();
        } catch (SQLException e) {
            throw new IOException(e);
        } finally {
            try (var files = Files.walk(directory)) {
                for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(file);
                }
            }
        }
    }
}
