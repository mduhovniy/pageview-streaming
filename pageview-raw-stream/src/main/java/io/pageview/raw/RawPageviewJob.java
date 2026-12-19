package io.pageview.raw;

import io.pageview.common.Settings;
import io.pageview.common.flink.DeliveryFilter;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.flink.PageviewSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.core.fs.Path;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Archive every unique delivery as Parquet. Raw needs no watermarks: the UTC event hour in the payload chooses
 * the prefix, so a visit from 11:59 delivered at 12:02 lands under hour 11.
 */
public final class RawPageviewJob {

    public static final String JOB_NAME = "pageview-raw-stream";
    static final int CHECKPOINT_SECONDS = 60;

    private RawPageviewJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnvironment();
        var env = JobSetup.environment(settings, CHECKPOINT_SECONDS);
        var deliveries = PageviewSource.read(env, settings, "raw-v2", DeliveryFilter.all(), WatermarkStrategy.noWatermarks());
        build(deliveries, settings, new Path(settings.require("output.uri")));
        env.execute(settings.get("job.name", JOB_NAME));
    }

    /**
     * After deduplication, {@code keyBy(partition)} sends each Kafka partition or Kinesis shard to one writer, so
     * the three deduplication workers do not each open files for every partition.
     */
    static void build(DataStream<PageviewEnvelope> deliveries, Settings settings, Path base) {
        PageviewSource.uniqueVisits(deliveries, settings)
                .keyBy(PageviewEnvelope::partition)
                .map(new Count()).uid("raw-count").name("Count archived")
                .sinkTo(RawParquet.sink(base)).uid("raw-parquet-sink").name("Raw Parquet parts");
    }

    /**
     * Chained to the writer, so it keeps the partition routing and sees the same checkpoints. Besides the counters
     * it reports {@code raw_uncommitted_age_ms}: how long the oldest received record has waited for the commit
     * that makes its part visible.
     */
    static final class Count extends RichMapFunction<PageviewEnvelope, PageviewEnvelope>
            implements CheckpointedFunction, CheckpointListener {
        private transient Counter archived;
        private transient Counter invalid;
        private transient UncommittedAge uncommitted;

        @Override
        public void open(OpenContext openContext) {
            var metrics = getRuntimeContext().getMetricGroup();
            archived = metrics.counter("raw_records_archived");
            invalid = metrics.counter("raw_records_invalid");
            uncommitted = new UncommittedAge();
            metrics.gauge("raw_uncommitted_age_ms", (Gauge<Long>) () -> uncommitted.millis(System.currentTimeMillis()));
        }

        @Override
        public PageviewEnvelope map(PageviewEnvelope e) {
            (e.valid() ? archived : invalid).inc();
            uncommitted.record(System.currentTimeMillis());
            return e;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            uncommitted.snapshot(context.getCheckpointId());
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            uncommitted.committed(checkpointId);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {
            // Nothing to restore: records replayed after a restore count as new arrivals.
        }
    }
}
