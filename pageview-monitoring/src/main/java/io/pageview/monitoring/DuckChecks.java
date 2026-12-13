package io.pageview.monitoring;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

/**
 * DuckDB SQL over downloaded snapshots. Each object is fetched in one GET first, so a query never reads across
 * an object replacement. Uses the built-in JSON reader only; no network extensions.
 */
public final class DuckChecks implements AutoCloseable {

    public record Row(String postcode, long rawViews, long liveViews) {
        public long gap() {
            return rawViews - liveViews;
        }
    }

    static final String RAW_COLUMNS = "{user_id:'BIGINT', postcode:'VARCHAR', webpage:'VARCHAR', timestamp:'BIGINT'}";
    static final String AGG_COLUMNS = "{postcode:'VARCHAR', window_start:'VARCHAR', pageviews:'BIGINT'}";

    private final Connection conn;

    public DuckChecks() throws SQLException {
        conn = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement s = conn.createStatement()) {
            s.execute("SET TimeZone = 'UTC'");
            // No network extensions; keep any spill inside the process's temporary directory (Lambda: /tmp).
            s.execute("SET autoinstall_known_extensions = false");
            s.execute("SET autoload_known_extensions = false");
            s.execute("SET temp_directory = '" + System.getProperty("java.io.tmpdir").replace("'", "''") + "/duckdb'");
        }
    }

    /**
     * Postcode comparison for one event minute: raw visits whose payload time falls in the minute, against the
     * live minute file. A raw-only or live-only postcode still appears. {@code userFilter} optionally limits the
     * raw side to a set of user ids (the fixture's reserved range).
     */
    public List<Row> compareMinute(Collection<Path> rawFiles, Path aggFile, long minuteStartSeconds,
                                   Collection<Long> userFilter) throws SQLException {
        String raw = rawFiles.isEmpty() ? "(SELECT NULL::VARCHAR AS postcode, NULL::BIGINT AS user_id, NULL::BIGINT AS \"timestamp\" WHERE false)"
                : "read_ndjson([" + rawFiles.stream().map(DuckChecks::quote).collect(Collectors.joining(","))
                + "], columns=" + RAW_COLUMNS + ", ignore_errors=true)";
        String live = aggFile == null ? "(SELECT NULL::VARCHAR AS postcode, NULL::BIGINT AS pageviews WHERE false)"
                : "read_ndjson(" + quote(aggFile) + ", columns=" + AGG_COLUMNS + ")";
        String users = userFilter == null || userFilter.isEmpty() ? ""
                : " AND user_id IN (" + userFilter.stream().map(String::valueOf).collect(Collectors.joining(",")) + ")";
        String sql = "WITH raw_counts AS (\n"
                + "  SELECT postcode, count(*) AS raw_views FROM " + raw + "\n"
                + "  WHERE \"timestamp\" >= " + minuteStartSeconds + " AND \"timestamp\" < " + (minuteStartSeconds + 60)
                + " AND postcode IS NOT NULL" + users + "\n"
                + "  GROUP BY postcode),\n"
                + "live_counts AS (SELECT postcode, pageviews AS live_views FROM " + live + ")\n"
                + "SELECT postcode, coalesce(raw_views, 0) AS raw_views, coalesce(live_views, 0) AS live_views\n"
                + "FROM raw_counts FULL OUTER JOIN live_counts USING (postcode)\n"
                + "ORDER BY postcode";
        List<Row> rows = new ArrayList<>();
        try (Statement s = conn.createStatement(); ResultSet r = s.executeQuery(sql)) {
            while (r.next()) {
                rows.add(new Row(r.getString(1), r.getLong(2), r.getLong(3)));
            }
        }
        return rows;
    }

    /** Raw and live totals of one event minute. A null side means that input was not available. */
    public record MinuteTotals(long minuteStartSeconds, long rawViews, Long liveViews) {
    }

    /**
     * Raw and live visit totals per UTC event minute in {@code [fromSeconds, toSeconds)}: the same comparison as the
     * documented recount, summed over postcodes. Minutes without any raw or live row are absent.
     */
    public List<MinuteTotals> minuteTotals(Collection<Path> rawFiles, Collection<Path> aggFiles, long fromSeconds,
                                           long toSeconds) throws SQLException {
        String raw = rawSource(rawFiles);
        String live = aggSource(aggFiles);
        String sql = "WITH archived AS (\n"
                + "  SELECT (\"timestamp\" // 60) * 60 AS minute_s, count(*) AS raw_views FROM " + raw + "\n"
                + "  WHERE postcode IS NOT NULL AND \"timestamp\" >= " + fromSeconds + " AND \"timestamp\" < " + toSeconds + "\n"
                + "  GROUP BY 1),\n"
                + "live AS (\n"
                + "  SELECT epoch(window_start::TIMESTAMPTZ)::BIGINT AS minute_s, sum(pageviews) AS live_views FROM " + live + "\n"
                + "  GROUP BY 1)\n"
                + "SELECT minute_s, coalesce(raw_views, 0), live_views\n"
                + "FROM archived FULL OUTER JOIN live USING (minute_s)\n"
                + "WHERE minute_s >= " + fromSeconds + " AND minute_s < " + toSeconds + "\n"
                + "ORDER BY minute_s";
        List<MinuteTotals> rows = new ArrayList<>();
        try (Statement s = conn.createStatement(); ResultSet r = s.executeQuery(sql)) {
            while (r.next()) {
                long live2 = r.getLong(3);
                rows.add(new MinuteTotals(r.getLong(1), r.getLong(2), r.wasNull() ? null : live2));
            }
        }
        return rows;
    }

    /** Live pageviews per postcode summed over the given minute files, largest first. */
    public List<Row> topPostcodes(Collection<Path> aggFiles, int limit) throws SQLException {
        if (aggFiles.isEmpty()) {
            return List.of();
        }
        String sql = "SELECT postcode, sum(pageviews) AS views FROM " + aggSource(aggFiles)
                + " GROUP BY postcode ORDER BY views DESC, postcode LIMIT " + limit;
        List<Row> rows = new ArrayList<>();
        try (Statement s = conn.createStatement(); ResultSet r = s.executeQuery(sql)) {
            while (r.next()) {
                rows.add(new Row(r.getString(1), 0, r.getLong(2)));
            }
        }
        return rows;
    }

    private static String rawSource(Collection<Path> rawFiles) {
        return rawFiles.isEmpty()
                ? "(SELECT NULL::VARCHAR AS postcode, NULL::BIGINT AS user_id, NULL::BIGINT AS \"timestamp\" WHERE false)"
                : "read_ndjson([" + rawFiles.stream().map(DuckChecks::quote).collect(Collectors.joining(","))
                + "], columns=" + RAW_COLUMNS + ", ignore_errors=true)";
    }

    private static String aggSource(Collection<Path> aggFiles) {
        return aggFiles.isEmpty()
                ? "(SELECT NULL::VARCHAR AS postcode, NULL::VARCHAR AS window_start, NULL::BIGINT AS pageviews WHERE false)"
                : "read_ndjson([" + aggFiles.stream().map(DuckChecks::quote).collect(Collectors.joining(","))
                + "], columns=" + AGG_COLUMNS + ")";
    }

    /** Number of lines in the minute file, and whether every row has the three expected fields. */
    public long aggRowCount(Path aggFile) throws SQLException {
        try (Statement s = conn.createStatement(); ResultSet r = s.executeQuery(
                "SELECT count(*) FROM read_ndjson(" + quote(aggFile) + ", columns=" + AGG_COLUMNS + ") "
                        + "WHERE postcode IS NOT NULL AND window_start IS NOT NULL AND pageviews > 0")) {
            r.next();
            return r.getLong(1);
        }
    }

    public static Path download(byte[] body, Path dir, String key) throws IOException {
        Path p = dir.resolve(key.replace('/', '_'));
        Files.write(p, body);
        return p;
    }

    private static String quote(Path p) {
        return "'" + p.toAbsolutePath().toString().replace("'", "''") + "'";
    }

    @Override
    public void close() throws SQLException {
        conn.close();
    }
}
