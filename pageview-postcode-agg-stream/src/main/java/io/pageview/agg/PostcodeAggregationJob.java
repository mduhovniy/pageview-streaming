package io.pageview.agg;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import io.pageview.common.flink.JobSetup;
import io.pageview.common.flink.PageviewEnvelope;
import io.pageview.common.flink.PageviewSource;
import io.pageview.common.store.ObjectStoreSpec;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import java.time.Duration;

/** Count by event minute and postcode. Broker time decides which visits make the cutoff. */
public final class PostcodeAggregationJob {

    public static final String JOB_NAME = "pageview-postcode-agg-stream";

    private PostcodeAggregationJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnvironment(args);
        var env = JobSetup.environment(settings);
        var deliveries = PageviewSource.read(env, settings, PageviewContract.AGG_GROUP);
        build(deliveries, settings, ObjectStoreSpec.fromSettings(settings));
        env.execute(settings.get("job.name", JOB_NAME));
    }

    static void build(DataStream<PageviewEnvelope> deliveries, Settings settings, ObjectStoreSpec output) {
        Duration grace = gracePeriod(settings);
        Duration futureSkew = settings.getSeconds("future.skew.seconds", 60);

        var visits = PageviewSource.uniqueVisits(deliveries, settings)
                .process(new ValidateFunction(futureSkew)).uid("validate").name("Validate pageview")
                .transform("Admit visits by arrival time", TypeInformation.of(VisitEvent.class), new MinuteAdmission(grace))
                .uid("minute-admission");

        // One key per minute keeps all its postcode counts together for a single sorted file.
        visits.keyBy(VisitEvent::minuteStart)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .aggregate(new CountPostcodes(), new CountPostcodes.ToMinute(grace.toMillis()),
                        Types.MAP(Types.STRING, Types.LONG), TypeInformation.of(MinuteResult.class))
                .uid("postcode-minute").name("Count postcodes per minute")
                .process(new MinutePublisher(output)).uid("minute-publisher").name("Publish minute object")
                .sinkTo(new DiscardingSink<>()).uid("published-keys").name("Published keys");
    }

    private static Duration gracePeriod(Settings settings) {
        String raw = settings.get("grace.seconds", "5");
        if (!raw.matches("\\d{1,4}") || Integer.parseInt(raw) > 3600) {
            throw new IllegalArgumentException("GRACE_SECONDS must be a whole number of seconds from 0 to 3600, got " + raw);
        }
        return Duration.ofSeconds(Integer.parseInt(raw));
    }
}
