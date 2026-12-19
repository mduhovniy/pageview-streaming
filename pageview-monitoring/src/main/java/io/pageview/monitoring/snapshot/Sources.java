package io.pageview.monitoring.snapshot;

import java.time.Instant;
import java.util.List;

/** Inputs of the snapshot besides the objects in S3. Every value carries its own sample time; null means unknown. */
public final class Sources {

    private Sources() {
    }

    /** One job's status as the platform reports it: Flink REST locally, Managed Flink on AWS. */
    public record JobHealth(String job, String state, Instant sampledAt) {
        public boolean running() {
            return "RUNNING".equals(state);
        }
    }

    /** The estimate flag applies to visit counters only. Missing measurements stay null. */
    public record Counters(Long duplicates, Long late, Long invalid, Long lag, String lagUnit, Instant sampledAt,
                           boolean estimated) {
        public static Counters unknown() {
            return new Counters(null, null, null, null, null, null, false);
        }
    }

    /** Job status for the generator, raw and aggregation jobs, in that order when known. */
    public interface HealthSource {
        List<JobHealth> jobs() throws Exception;
    }

    public interface CounterSource {
        Counters counters() throws Exception;
    }

    /** Logical job names shown on the dashboard. Never console links, ids or account details. */
    public static final List<String> JOBS = List.of("generator", "raw", "aggregation");
}
