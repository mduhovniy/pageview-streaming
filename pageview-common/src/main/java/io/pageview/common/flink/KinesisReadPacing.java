package io.pageview.common.flink;

import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.services.kinesis.model.GetRecordsRequest;

import java.util.concurrent.TimeUnit;

/**
 * The connector's empty-response delay leaves a busy shard unpaced. The SDK loads this interceptor
 * once per Kinesis client using its execution.interceptors resource. Each polling client gets two
 * GetRecords attempts per second, including retries, so the two readers stay inside the five reads per
 * second each shard allows. If reads still throttle, switch both readers to enhanced fan-out instead.
 * Writes are unaffected.
 */
public final class KinesisReadPacing implements ExecutionInterceptor {
    private static final long INTERVAL = TimeUnit.MILLISECONDS.toNanos(500);
    private long lastAttempt;
    private boolean sent;

    @Override
    public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
        if (context.request() instanceof GetRecordsRequest) {
            awaitTurn();
        }
    }

    private synchronized void awaitTurn() {
        while (sent) {
            long remaining = INTERVAL - (System.nanoTime() - lastAttempt);
            if (remaining <= 0) {
                break;
            }
            try {
                TimeUnit.NANOSECONDS.sleep(remaining);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Kinesis reader interrupted", interrupted);
            }
        }
        lastAttempt = System.nanoTime();
        sent = true;
    }
}
