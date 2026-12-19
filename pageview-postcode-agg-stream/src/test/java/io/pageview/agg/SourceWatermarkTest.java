package io.pageview.agg;

import io.pageview.common.flink.DeliveryFilter;
import io.pageview.common.flink.Envelopes;
import io.pageview.common.flink.KafkaEnvelopeDeserializer;
import io.pageview.common.flink.PageviewEnvelope;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkOutputMultiplexer;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.util.SimpleUserCodeClassLoader;
import org.apache.flink.util.UserCodeClassLoader;
import org.apache.flink.util.clock.ManualClock;
import org.apache.flink.util.clock.RelativeClock;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Drive the real deserializer and watermark strategy, with Flink combining the active splits. */
class SourceWatermarkTest implements WatermarkOutput {
    private static final long START = Instant.parse("2026-12-12T10:00:00Z").toEpochMilli();
    private final ManualClock clock = new ManualClock();
    private long watermark;

    private class Context implements WatermarkGeneratorSupplier.Context, DeserializationSchema.InitializationContext {
        public MetricGroup getMetricGroup() { return new UnregisteredMetricsGroup(); }
        public RelativeClock getInputActivityClock() { return clock; }
        public UserCodeClassLoader getUserCodeClassLoader() {
            return SimpleUserCodeClassLoader.create(getClass().getClassLoader());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"malformed", "future", "valid"})
    void onlyValidTrafficKeepsASlowPartitionActive(String kind) throws Exception {
        var source = new KafkaEnvelopeDeserializer(DeliveryFilter.countable(Duration.ofSeconds(60)));
        source.open(new Context());
        var strategy = PostcodeAggregationJob.watermarks(Duration.ofSeconds(5), Duration.ofSeconds(30));
        var assigner = strategy.createTimestampAssigner(UnregisteredMetricsGroup::new);
        var generators = List.of(strategy.createWatermarkGenerator(new Context()),
                strategy.createWatermarkGenerator(new Context()));
        var outputs = new WatermarkOutputMultiplexer(this);
        outputs.registerNewOutput("0");
        outputs.registerNewOutput("1");

        for (long t = START; t <= START + 125_000; t += 5_000) {
            clock.advanceTime(Duration.ofSeconds(5));
            for (int partition = 0; partition < 2; partition++) {
                String value = Envelopes.json(1, "SW19", t / 1000);
                if (partition == 0 && t > START) {
                    value = switch (kind) {
                        case "malformed" -> "not json";
                        case "future" -> Envelopes.json(1, "SW19", t / 1000 + 600);
                        default -> Envelopes.json(1, "SW19", START / 1000);
                    };
                }
                var record = new ConsumerRecord<>("pageviews", partition, 0L, t, TimestampType.LOG_APPEND_TIME,
                        36, value.length(), UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8),
                        value.getBytes(StandardCharsets.UTF_8), new RecordHeaders(), Optional.empty());
                var visits = new ArrayList<PageviewEnvelope>();
                source.deserialize(record, new ListCollector<>(visits));
                var generator = generators.get(partition);
                var output = outputs.getDeferredOutput(Integer.toString(partition));
                for (var visit : visits) {
                    generator.onEvent(visit, assigner.extractTimestamp(visit, t), output);
                }
                generator.onPeriodicEmit(output);
            }
            outputs.onPeriodicEmit();
        }
        // Two full minutes close unless an active split keeps sending old, valid visits.
        assertThat(watermark).isEqualTo(kind.equals("valid") ? START - 5_001 : START + 119_999);
    }

    public void emitWatermark(Watermark value) { watermark = value.getTimestamp(); }
    public void markIdle() {}
    public void markActive() {}
}
