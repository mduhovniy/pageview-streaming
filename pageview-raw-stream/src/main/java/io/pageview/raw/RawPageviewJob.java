package io.pageview.raw;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

/** Archive original payloads by the hour they arrived at the broker. */
public final class RawPageviewJob {

    public static final String JOB_NAME = "pageview-raw-stream";

    private RawPageviewJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnvironment(args);
        var output = ObjectStoreSpec.fromSettings(settings);
        var refresh = settings.getSeconds("raw.refresh.seconds", 15);
        if (refresh.toMillis() < 1000) {
            throw new IllegalArgumentException("RAW_REFRESH_SECONDS must be at least 1");
        }

        var env = JobSetup.environment(settings);
        var deliveries = PageviewSource.read(env, settings, PageviewContract.RAW_GROUP);
        PageviewSource.uniqueVisits(deliveries, settings)
                .keyBy(visit -> 0) // One writer owns the current hour, across all postcodes.
                .process(new RawHourWriter(output, refresh))
                .uid("raw-hour-writer").name("Raw hour snapshot writer")
                .sinkTo(new DiscardingSink<>()).uid("published-keys").name("Published keys");

        env.execute(settings.get("job.name", JOB_NAME));
    }
}
