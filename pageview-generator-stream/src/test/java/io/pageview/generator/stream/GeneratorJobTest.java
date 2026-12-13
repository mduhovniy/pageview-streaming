package io.pageview.generator.stream;

import io.pageview.common.PageviewContract;
import io.pageview.common.traffic.TrafficConfig;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.Assertions.assertThat;

class GeneratorJobTest {

    record Seen(long atMillis, OutgoingRecord record) {
    }

    static final ConcurrentLinkedQueue<Seen> SEEN = new ConcurrentLinkedQueue<>();

    static final class CollectingSink implements Sink<OutgoingRecord> {
        @Override
        public SinkWriter<OutgoingRecord> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override
                public void write(OutgoingRecord element, Context ctx) {
                    SEEN.add(new Seen(System.currentTimeMillis(), element));
                }

                @Override
                public void flush(boolean endOfInput) {
                }

                @Override
                public void close() {
                }
            };
        }
    }

    /** Rate-limited and continuous: the configured visits per second, and no end of its own. */
    @ParameterizedTest
    @ValueSource(ints = {1, 5})
    void producesTheConfiguredRateContinuously(int tps) throws Exception {
        SEEN.clear();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(500L);
        GeneratorJob.build(env, new TrafficConfig(tps, 0, 2, 0, 1), new CollectingSink());
        JobClient job = env.executeAsync("generator-rate");
        try {
            long deadline = System.currentTimeMillis() + 30_000;
            while (SEEN.stream().noneMatch(s -> !s.record().progress) && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            long start = System.currentTimeMillis();
            Thread.sleep(6_000);
            long end = System.currentTimeMillis();
            List<Seen> window = SEEN.stream().filter(s -> !s.record().progress && s.atMillis() >= start && s.atMillis() < end).toList();
            double rate = window.size() * 1000.0 / (end - start);
            assertThat(rate).isBetween(tps * 0.6, tps * 1.4);
            assertThat(job.getJobStatus().get().isGloballyTerminalState()).isFalse();
        } finally {
            job.cancel().get();
        }
    }

    @Test
    void kafkaRecordsFollowTheHeaderContract() {
        var serializer = new PageviewSink.KafkaSerializer("pageviews");
        OutgoingRecord visit = OutgoingRecord.visit("6f1c1c4e-1f9b-4d55-9b5c-2b1d7f0e6a11", 42, 1L,
                "{}".getBytes(StandardCharsets.UTF_8));
        ProducerRecord<byte[], byte[]> v = serializer.serialize(visit, null, null);
        assertThat(v.topic()).isEqualTo("pageviews");
        assertThat(v.timestamp()).isNull();
        assertThat(new String(v.key(), StandardCharsets.UTF_8)).isEqualTo("42");
        assertThat(new String(v.headers().lastHeader(PageviewContract.HEADER_EVENT_ID).value(), StandardCharsets.UTF_8))
                .isEqualTo(visit.eventId);
        assertThat(v.value()).isEqualTo(visit.value);

        ProducerRecord<byte[], byte[]> p = serializer.serialize(OutgoingRecord.progressRecord(), null, null);
        assertThat(p.key()).isNull();
        assertThat(p.value()).isEmpty();
        assertThat(new String(p.headers().lastHeader(PageviewContract.HEADER_RECORD_TYPE).value(), StandardCharsets.UTF_8))
                .isEqualTo("progress");
        assertThat(p.headers().lastHeader(PageviewContract.HEADER_EVENT_ID)).isNull();
    }

    @Test
    void kinesisPartitionKeysCarryTheIdentity() {
        OutgoingRecord visit = OutgoingRecord.visit("6f1c1c4e-1f9b-4d55-9b5c-2b1d7f0e6a11", 42, 1L, new byte[0]);
        assertThat(visit.kinesisPartitionKey()).isEqualTo("v1:visit:6f1c1c4e-1f9b-4d55-9b5c-2b1d7f0e6a11");
        assertThat(OutgoingRecord.progressRecord().kinesisPartitionKey()).isEqualTo("v1:progress");
    }
}
