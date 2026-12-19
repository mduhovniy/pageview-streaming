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
        try (var env = JobSetup.environment(Settings.of(Map.of()), 10)) {
            env.fromData(1).print();
            assertThatThrownBy(() -> env.executeAsync("configuration-check"))
                    .isInstanceOf(UnsupportedOperationException.class).hasMessage("reached executor selection");
            assertThat(env.getConfiguration().toMap()).containsAllEntriesOf(runtime.toMap());
        } finally {
            StreamContextEnvironment.unsetAsContext();
        }
    }
}
