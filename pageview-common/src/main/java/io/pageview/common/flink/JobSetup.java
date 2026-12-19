package io.pageview.common.flink;

import io.pageview.common.Settings;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Execution settings shared by all three jobs. Parallelism comes from the cluster or Managed Flink. */
public final class JobSetup {

    private JobSetup() {
    }

    /**
     * Exactly-once checkpoints every {@code CHECKPOINT_INTERVAL_SECONDS}, defaulting to the job's own interval:
     * 60 s for raw, 10 s for aggregation and generation. Finished files become visible on checkpoint commit.
     */
    public static StreamExecutionEnvironment environment(Settings s, int defaultCheckpointSeconds) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Managed Flink validates the entire configuration at submission. Keep its runtime policy intact.
        if (!env.getConfiguration().get(DeploymentOptions.PROGRAM_CONFIG_ENABLED)) {
            return env;
        }
        env.setMaxParallelism(s.getInt("max.parallelism", 128));
        long intervalMs = s.getSeconds("checkpoint.interval.seconds", defaultCheckpointSeconds).toMillis();
        env.enableCheckpointing(intervalMs, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(Math.min(intervalMs / 2, 5_000L));
        env.getCheckpointConfig().setCheckpointTimeout(120_000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        // Keep the newest checkpoints after a cancel or crash so a resubmitted job can resume from them.
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        return env;
    }
}
