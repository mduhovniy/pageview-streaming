package io.pageview.monitoring.snapshot;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Laptop sources: the Flink session cluster's REST API and Prometheus. Both are internal Compose services. */
public final class LocalSources {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    /** The Flink job for each logical name on the dashboard. */
    static final Map<String, String> FLINK_JOBS = Map.of(
            "generator", "pageview-generator-stream",
            "raw", "pageview-raw-stream",
            "aggregation", "pageview-postcode-agg-stream");

    private LocalSources() {
    }

    static JsonNode get(String url) throws Exception {
        HttpResponse<byte[]> r = HTTP.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        if (r.statusCode() != 200) {
            throw new IllegalStateException("HTTP " + r.statusCode() + " from " + URI.create(url).getHost());
        }
        return MAPPER.readTree(r.body());
    }

    /** Status of the newest run of each job from {@code /jobs/overview}. A job never submitted is {@code ABSENT}. */
    public record FlinkRest(String baseUrl) implements Sources.HealthSource {
        @Override
        public List<Sources.JobHealth> jobs() throws Exception {
            JsonNode overview = get(baseUrl.replaceAll("/+$", "") + "/jobs/overview");
            Instant now = Instant.now();
            List<Sources.JobHealth> out = new ArrayList<>();
            for (String name : Sources.JOBS) {
                String flinkName = FLINK_JOBS.get(name);
                String state = "ABSENT";
                long newest = Long.MIN_VALUE;
                for (JsonNode job : overview.path("jobs")) {
                    if (flinkName.equals(job.path("name").asText()) && job.path("start-time").asLong() > newest) {
                        newest = job.path("start-time").asLong();
                        state = job.path("state").asText("UNKNOWN");
                    }
                }
                out.add(new Sources.JobHealth(name, state, now));
            }
            return out;
        }
    }

    /** Instant queries against Prometheus for the aggregation job's business counters and the consumer lag. */
    public record Prometheus(String baseUrl) implements Sources.CounterSource {
        static final String AGG = selector("aggregation");

        private static String selector(String job) {
            return "{job_name=\"" + FLINK_JOBS.get(job).replace('-', '_') + "\"}";
        }

        static final String OP = "flink_taskmanager_job_task_operator_";

        @Override
        public Sources.Counters counters() throws Exception {
            Long kafkaLag = scalar("max(" + OP + "KafkaSourceReader_KafkaConsumer_records_lag_max)");
            Long kinesisLag = kafkaLag == null ? scalar("max(" + OP + "millisBehindLatest)") : null;
            return new Sources.Counters(
                    scalar("sum(" + OP + "duplicates" + AGG + ")"),
                    scalar("clamp_min(sum(" + OP + "late_visits" + AGG + ") - sum(" + OP + "late_after_close_before_cutoff" + AGG + "), 0)"),
                    scalar("sum(" + OP + "invalid_records" + AGG + ")"),
                    kafkaLag != null ? kafkaLag : kinesisLag,
                    kafkaLag != null ? "records" : kinesisLag != null ? "ms" : null,
                    Instant.now(), probeMinuteSeconds());
        }

        /** The generator reports zero until it has selected the startup minute. */
        public Long probeMinuteSeconds() throws Exception {
            return scalar("max(" + OP + "KinesisAnalytics_ProbeMinute" + selector("generator") + " > 0)");
        }

        Long scalar(String promql) throws Exception {
            JsonNode r = get(baseUrl.replaceAll("/+$", "") + "/api/v1/query?query="
                    + URLEncoder.encode(promql, StandardCharsets.UTF_8));
            JsonNode result = r.path("data").path("result");
            if (!result.isArray() || result.isEmpty()) {
                return null;
            }
            String v = result.get(0).path("value").path(1).asText(null);
            if (v == null || v.equals("NaN")) {
                return null;
            }
            return Math.round(Double.parseDouble(v));
        }
    }
}
