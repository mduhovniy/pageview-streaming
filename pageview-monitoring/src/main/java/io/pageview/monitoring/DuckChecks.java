package io.pageview.monitoring;

import io.pageview.common.OutputLayout;
import io.pageview.common.store.ObjectStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static io.pageview.common.OutputLayout.HOUR_MS;
import static io.pageview.common.OutputLayout.MINUTE_MS;

/** Compare archived visits and final counts by event minute and postcode in one DuckDB query. */
public final class DuckChecks implements AutoCloseable {

    public record Row(String postcode, long rawViews, long liveViews) {
        public long gap() {
            return rawViews - liveViews;
        }
    }

    /** A missing file and a published file with no rows have different meanings on the dashboard. */
    public record Minute(long start, boolean published, List<Row> rows) {
        public long rawViews() {
            return rows.stream().mapToLong(Row::rawViews).sum();
        }

        public long liveViews() {
            return rows.stream().mapToLong(Row::liveViews).sum();
        }
    }

    private final Path directory;

    public DuckChecks() throws IOException {
        directory = Files.createTempDirectory("recount");
    }

    /** Read complete event minutes, including visits delivered in a later arrival hour. */
    public List<Minute> read(ObjectStore store, long now, int lookbackMinutes) throws IOException, SQLException {
        long until = OutputLayout.minuteStart(now);
        long from = until - lookbackMinutes * MINUTE_MS;
        var live = new HashMap<Long, Path>();
        for (long minute = from; minute < until; minute += MINUTE_MS) {
            String key = OutputLayout.aggMinuteKey(minute);
            var object = store.get(key);
            if (object.isPresent()) {
                live.put(minute, download(key, object.get().body()));
            }
        }
        var raw = new ArrayList<Path>();
        for (long hour = OutputLayout.hourStart(from); hour <= now; hour += HOUR_MS) {
            String key = OutputLayout.rawHourKey(hour);
            var object = store.get(key);
            if (object.isPresent()) {
                raw.add(download(key, object.get().body()));
            }
        }
        var counts = compare(raw, live.values(), from, until);
        var minutes = new ArrayList<Minute>();
        for (long minute = from; minute < until; minute += MINUTE_MS) {
            minutes.add(new Minute(minute, live.containsKey(minute), counts.getOrDefault(minute, List.of())));
        }
        return minutes;
    }

    /** Recount the exact bytes the startup verifier has just checked. */
    List<Row> compareProbe(Map<String, byte[]> raw, byte[] live, long minute) throws IOException, SQLException {
        var paths = new ArrayList<Path>();
        for (var file : raw.entrySet()) {
            paths.add(download(file.getKey(), file.getValue()));
        }
        Path probe = download(OutputLayout.aggMinuteKey(minute), live);
        return compare(paths, List.of(probe), minute, minute + MINUTE_MS).getOrDefault(minute, List.of());
    }

    private Map<Long, List<Row>> compare(Collection<Path> raw, Collection<Path> live, long from, long until)
            throws SQLException {
        String archived = raw.isEmpty()
                ? "(SELECT NULL::VARCHAR AS postcode, NULL::BIGINT AS \"timestamp\" WHERE false)"
                : "read_ndjson(" + paths(raw) + ", columns={postcode:'VARCHAR', timestamp:'BIGINT'}, ignore_errors=true)";
        String published = live.isEmpty()
                ? "(SELECT NULL::VARCHAR AS postcode, NULL::VARCHAR AS window_start, NULL::BIGINT AS pageviews WHERE false)"
                : "read_ndjson(" + paths(live) + ", columns={postcode:'VARCHAR', window_start:'VARCHAR', pageviews:'BIGINT'})";

        String sql = """
                WITH archived AS (
                    SELECT ("timestamp" // 60) * 60000 AS minute_ms, postcode, count(*) AS raw_views
                    FROM %s
                    WHERE "timestamp" >= %d AND "timestamp" < %d AND postcode IS NOT NULL
                    GROUP BY minute_ms, postcode
                ), live AS (
                    SELECT epoch_ms(window_start::TIMESTAMPTZ) AS minute_ms, postcode, sum(pageviews) AS live_views
                    FROM %s
                    GROUP BY minute_ms, postcode
                )
                SELECT minute_ms, postcode, coalesce(raw_views, 0), coalesce(live_views, 0)
                FROM archived FULL OUTER JOIN live USING (minute_ms, postcode)
                ORDER BY minute_ms, postcode
                """.formatted(archived, from / 1000, until / 1000, published);

        var counts = new HashMap<Long, List<Row>>();
        try (var connection = DriverManager.getConnection("jdbc:duckdb:");
             var statement = connection.createStatement()) {
            statement.execute("SET TimeZone = 'UTC'");
            statement.execute("SET autoinstall_known_extensions = false");
            statement.execute("SET autoload_known_extensions = false");
            statement.execute("SET temp_directory = " + quote(directory.resolve("spill")));
            try (var result = statement.executeQuery(sql)) {
                while (result.next()) {
                    var row = new Row(result.getString(2), result.getLong(3), result.getLong(4));
                    counts.computeIfAbsent(result.getLong(1), ignored -> new ArrayList<>()).add(row);
                }
            }
        }
        return counts;
    }

    private Path download(String key, byte[] body) throws IOException {
        return Files.write(directory.resolve(key.replace('/', '_')), body);
    }

    private static String paths(Collection<Path> files) {
        return files.stream().map(DuckChecks::quote).collect(Collectors.joining(", ", "[", "]"));
    }

    private static String quote(Path file) {
        return "'" + file.toAbsolutePath().toString().replace("'", "''") + "'";
    }

    @Override
    public void close() throws IOException {
        try (var files = Files.walk(directory)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(file);
            }
        }
    }
}
