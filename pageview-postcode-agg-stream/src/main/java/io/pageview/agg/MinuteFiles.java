package io.pageview.agg;

import io.pageview.common.OutputLayout;
import org.apache.flink.api.common.serialization.Encoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;

/** One UTF-8 NDJSON part per closed minute under {@code agg/date=…/hour=…/minute=…/}, visible on checkpoint commit. */
final class MinuteFiles {

    private MinuteFiles() {
    }

    static FileSink<MinuteResult> sink(Path base) {
        Encoder<MinuteResult> encoder = (minute, stream) -> stream.write(minute.ndjson());
        return FileSink.forRowFormat(base, encoder)
                .withBucketAssigner(new Buckets())
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withOutputFileConfig(OutputFileConfig.builder()
                        .withPartPrefix(OutputLayout.PART_PREFIX).withPartSuffix(OutputLayout.AGG_SUFFIX).build())
                .build();
    }

    /** The window start, not processing time, chooses the path. */
    static final class Buckets implements BucketAssigner<MinuteResult, String> {
        @Override
        public String getBucketId(MinuteResult minute, Context context) {
            return OutputLayout.aggBucket(minute.minuteStart());
        }

        @Override
        public SimpleVersionedSerializer<String> getSerializer() {
            return SimpleVersionedStringSerializer.INSTANCE;
        }
    }
}
