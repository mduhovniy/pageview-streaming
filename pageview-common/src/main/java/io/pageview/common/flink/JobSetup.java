package io.pageview.common.flink;

import io.pageview.common.Settings;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Execution settings shared by both jobs. */
public final class JobSetup {

    private JobSetup() {
    }

    public static StreamExecutionEnvironment environment(Settings s) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setMaxParallelism(s.getInt("max.parallelism", 128));
        long intervalMs = s.getSeconds("checkpoint.interval.seconds", 10).toMillis();
        env.enableCheckpointing(intervalMs, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(Math.min(intervalMs / 2, 5_000L));
        env.getCheckpointConfig().setCheckpointTimeout(60_000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        // Keep the newest checkpoints after a cancel or crash so a resubmitted job can resume from them.
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        return env;
    }
}
