package io.pageview.generator.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.Pageview;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;

import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;

/** The seed and sequence number reproduce the traffic mix. Each new visit gets a fresh UUID and timestamp. */
final class SyntheticTraffic extends RichMapFunction<Long, Visit> {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> PAGES = List.of(
            "www.website.com/index.html", "www.website.com/pricing.html", "www.website.com/docs/getting-started.html",
            "www.website.com/blog/streaming.html", "www.website.com/products.html", "www.website.com/contact.html");

    private final TrafficConfig config;
    private transient Counter visits;

    SyntheticTraffic(TrafficConfig config) {
        this.config = config;
    }

    @Override
    public void open(OpenContext context) {
        var metrics = getRuntimeContext().getMetricGroup();
        visits = metrics.counter("generator_visits");
        metrics.gauge("generator_requested_tps", (Gauge<Integer>) config::tps);
        metrics.gauge("generator_late_percent_milli", (Gauge<Long>) () -> Math.round(config.latePercent() * 1000));
        metrics.gauge("generator_duplicate_percent_milli", (Gauge<Long>) () -> Math.round(config.duplicatePercent() * 1000));
        metrics.gauge("generator_late_delay_minutes", (Gauge<Integer>) config::lateDelayMinutes);
    }

    @Override
    public Visit map(Long index) throws Exception {
        var random = new SplittableRandom(config.seed() + index);
        var visit = new Pageview(1 + random.nextInt(50_000), PostcodeCatalogue.skewedPostcode(random.nextDouble()),
                PAGES.get(random.nextInt(PAGES.size())), System.currentTimeMillis() / 1000);
        visits.inc();
        return new Visit(UUID.randomUUID().toString(), JSON.writeValueAsBytes(visit),
                random.nextDouble(100) < config.latePercent(), random.nextDouble(100) < config.duplicatePercent());
    }
}
