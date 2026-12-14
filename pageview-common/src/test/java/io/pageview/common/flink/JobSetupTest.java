package io.pageview.common.flink;

import io.pageview.common.Settings;
import org.apache.flink.client.program.StreamContextEnvironment;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.DefaultExecutorServiceLoader;
import org.apache.flink.core.execution.PipelineExecutorFactory;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobSetupTest {

    @Test
    void respectsLockedRuntimeSettingsThroughSubmission() throws Exception {
        Configuration runtime = new Configuration()
                .set(DeploymentOptions.PROGRAM_CONFIG_ENABLED, false)
                .set(DeploymentOptions.TARGET, "test")
                .set(CoreOptions.DEFAULT_PARALLELISM, 1)
                .set(PipelineOptions.MAX_PARALLELISM, 128)
                .set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE)
                .set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(10))
                .set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofSeconds(5))
                .set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofHours(1))
                .set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, Integer.MAX_VALUE)
                .set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                        ExternalizedCheckpointRetention.DELETE_ON_CANCELLATION);
        // Flink validates configuration before asking for an executor. Stop there without running a cluster.
        var offline = new DefaultExecutorServiceLoader() {
            @Override
            public PipelineExecutorFactory getExecutorFactory(Configuration configuration) {
                throw new UnsupportedOperationException("reached executor selection");
            }
        };
        StreamContextEnvironment.setAsContext(offline, runtime, getClass().getClassLoader(),
                1, 1, true, null, null, List.of());
        try (var env = JobSetup.environment(Settings.of(Map.of()))) {
            env.fromData(1).print();
            assertThatThrownBy(() -> env.executeAsync("configuration-check"))
                    .isInstanceOf(UnsupportedOperationException.class).hasMessage("reached executor selection");
            assertThat(env.getConfiguration().toMap()).containsAllEntriesOf(runtime.toMap());
        } finally {
            StreamContextEnvironment.unsetAsContext();
        }
    }

    @Test
    void localJobsKeepTheirCheckpointPolicy() throws Exception {
        try (var env = JobSetup.environment(Settings.of(Map.of("CHECKPOINT_INTERVAL_SECONDS", "4")))) {
            assertThat(env.getParallelism()).isEqualTo(1);
            assertThat(env.getMaxParallelism()).isEqualTo(128);
            var checkpoints = env.getCheckpointConfig();
            assertThat(checkpoints.getCheckpointingConsistencyMode()).isEqualTo(CheckpointingMode.EXACTLY_ONCE);
            assertThat(checkpoints.getCheckpointInterval()).isEqualTo(4_000L);
            assertThat(checkpoints.getMinPauseBetweenCheckpoints()).isEqualTo(2_000L);
            assertThat(checkpoints.getCheckpointTimeout()).isEqualTo(60_000L);
            assertThat(checkpoints.getTolerableCheckpointFailureNumber()).isEqualTo(3);
            assertThat(checkpoints.getExternalizedCheckpointRetention())
                    .isEqualTo(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        }
    }
}
