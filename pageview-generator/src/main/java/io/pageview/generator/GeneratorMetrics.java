package io.pageview.generator;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Generator metrics. Intended injections (duplicates, delays) are labelled separately from observed sends.
 * No user, event-id or URL labels.
 */
public final class GeneratorMetrics {

    public final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

    public final Counter uniqueVisits = Counter.builder("generator.visits.unique")
            .description("Logical visits created (each with a new event id)").register(registry);
    public final Counter duplicatesInjected = Counter.builder("generator.duplicates.injected")
            .description("Intentional resends with the same id and bytes").register(registry);
    public final Counter delaysInjected = Counter.builder("generator.delays.injected")
            .description("Visits whose send was deliberately delayed").register(registry);
    public final Counter sendsAcked = Counter.builder("generator.sends.acked")
            .description("Business records acknowledged by Kafka (includes duplicates)").register(registry);
    public final Counter sendFailures = Counter.builder("generator.send.failures")
            .description("Business or progress sends that Kafka did not acknowledge").register(registry);
    public final Counter progressSent = Counter.builder("generator.progress.acked")
            .description("Progress records acknowledged by Kafka").register(registry);
    public final Timer ackLatency = Timer.builder("generator.ack.latency")
            .description("Time from send to Kafka acknowledgement")
            .publishPercentiles(0.5, 0.99)
            .register(registry);

    public final AtomicLong requestedRatePerSecMilli = new AtomicLong();
    public final AtomicLong paused = new AtomicLong();
    public final AtomicLong completed = new AtomicLong();
    public final AtomicLong pending = new AtomicLong();
    public final AtomicLong lastAckBrokerMillis = new AtomicLong();

    public GeneratorMetrics() {
        Gauge.builder("generator.requested.rate", requestedRatePerSecMilli, v -> v.get() / 1000.0)
                .description("Requested visits per second").register(registry);
        Gauge.builder("generator.paused", paused, AtomicLong::get).register(registry);
        Gauge.builder("generator.completed", completed, AtomicLong::get)
                .description("1 when a bounded run has finished").register(registry);
        Gauge.builder("generator.pending.sends", pending, AtomicLong::get)
                .description("Scheduled or in-flight business sends").register(registry);
        Gauge.builder("generator.last.ack.broker.timestamp.seconds", lastAckBrokerMillis, v -> v.get() / 1000.0)
                .register(registry);
    }
}
