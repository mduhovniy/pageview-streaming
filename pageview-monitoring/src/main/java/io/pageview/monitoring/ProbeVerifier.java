package io.pageview.monitoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pageview.common.OutputLayout;
import io.pageview.common.Pageview;
import io.pageview.monitoring.store.ObjectStore;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Local end-to-end check. The generator never uses these two postcodes. */
final class ProbeVerifier {
    static final String POSTCODE = "ZZ99 9ZZ";
    static final String CLOSING_POSTCODE = "ZZ99 9ZY";
    private static final ObjectMapper JSON = new ObjectMapper();

    interface Time {
        long now();

        default void sleep(long millis) throws InterruptedException {
            Thread.sleep(millis);
        }
    }

    private final ObjectStore store;
    private final Producer<byte[], byte[]> producer;
    private final String topic;
    private final int partitions;
    private final Duration grace;
    private final Time time;
    private final ExecutorService reads = Executors.newSingleThreadExecutor();
    private long deadline;

    ProbeVerifier(ObjectStore store, Producer<byte[], byte[]> producer, String topic, int partitions, Duration grace) {
        this(store, producer, topic, partitions, grace, System::currentTimeMillis);
    }

    ProbeVerifier(ObjectStore store, Producer<byte[], byte[]> producer, String topic, int partitions, Duration grace,
                  Time time) {
        this.store = store;
        this.producer = producer;
        this.topic = topic;
        this.partitions = partitions;
        this.grace = grace;
        this.time = time;
    }

    static Duration defaultTimeout(Duration grace) {
        return grace.plusSeconds(420);
    }

    boolean verify(Duration timeout) throws Exception {
        long start = time.now();
        deadline = start + timeout.toMillis();
        // Move to the next minute if less than 20 seconds remain for the live visits.
        long minute = OutputLayout.minuteStart(start);
        if (start - minute > 40_000) {
            minute += OutputLayout.MINUTE_MS;
        }
        long closeAt = minute + OutputLayout.MINUTE_MS + grace.toMillis() + 1_000;
        if (closeAt + 150_000 > deadline) {
            System.err.println("FAIL  VERIFY_TIMEOUT_SECONDS must cover the probe minute, grace and 150 s for commits");
            return false;
        }
        try {
            run(minute, closeAt);
            remaining();
            System.out.println("RESULT: PASS");
            return true;
        } catch (TimeoutException e) {
            System.err.println("FAIL  Timed out verifying " + OutputLayout.isoSeconds(minute));
            return false;
        } finally {
            reads.shutdownNow();
        }
    }

    private void run(long minute, long closeAt) throws Exception {
        sleepUntil(minute + 1_000);
        Set<ByteBuffer> originals = new HashSet<>();
        for (int i = 1; i <= 4; i++) {
            var visit = visit(POSTCODE, i, minute / 1000 + 10 + i, null);
            originals.add(ByteBuffer.wrap(visit.value()));
            send(visit);
            if (i == 1) {
                send(visit); // Same event ID and original bytes.
            }
        }
        System.out.println("Sent four unique visits and one retry for " + POSTCODE + " at " + OutputLayout.isoSeconds(minute));

        // Use a different postcode so the next run can probe the following minute.
        sleepUntil(closeAt);
        for (int p = 0; p < partitions; p++) {
            send(visit(CLOSING_POSTCODE, 100 + p, time.now() / 1000, p));
        }
        System.out.println("Sent a next-minute visit to each of " + partitions + " partitions");

        try (var duck = new DuckChecks()) {
            Long live;
            while ((live = liveCount(duck, minute)) == null) {
                pause();
            }
            if (live != 4) {
                throw new IllegalStateException("Aggregate counted " + live + " probe visits, expected 4");
            }
            System.out.println("PASS  One aggregate result counts four visits for " + OutputLayout.isoSeconds(minute));

            var late = visit(POSTCODE, 5, minute / 1000 + 30, null);
            originals.add(ByteBuffer.wrap(late.value()));
            send(late);
            System.out.println("Sent a fifth unique visit for the closed minute");
            awaitRaw(duck, minute, originals);
            System.out.println("PASS  Raw archive holds the five original payloads once each, byte for byte");

            if (!Long.valueOf(4).equals(liveCount(duck, minute))) {
                throw new IllegalStateException("The aggregate changed after the late visit");
            }
        }
        remaining();
        System.out.println("PASS  The late visit stayed out of the live count");
    }

    private ProducerRecord<byte[], byte[]> visit(String postcode, long user, long seconds, Integer partition) throws Exception {
        byte[] value = JSON.writeValueAsBytes(new Pageview(user, postcode, "www.website.com/verify.html", seconds));
        byte[] id = UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8);
        return new ProducerRecord<>(topic, partition, id, value);
    }

    private void send(ProducerRecord<byte[], byte[]> visit) throws Exception {
        remaining();
        producer.send(visit).get(Math.min(30_000, remaining()), TimeUnit.MILLISECONDS);
    }

    private Long liveCount(DuckChecks duck, long minute) throws Exception {
        var parts = read(() -> store.list(OutputLayout.aggBucket(minute) + "/")).stream()
                .filter(o -> OutputLayout.isAggPart(o.key())).toList();
        if (parts.size() > 1) {
            throw new IllegalStateException("Multiple aggregate results for " + OutputLayout.isoSeconds(minute));
        }
        Path file = duck.tempFile();
        if (parts.isEmpty() || !read(() -> store.download(parts.get(0).key(), file))) {
            return null;
        }
        long count = duck.countAgg(file).getOrDefault(minute, Map.of()).getOrDefault(POSTCODE, 0L);
        remaining();
        return count;
    }

    private void awaitRaw(DuckChecks duck, long minute, Set<ByteBuffer> expected) throws Exception {
        Set<ObjectStore.Listed> seen = new HashSet<>();
        Set<ByteBuffer> found = new HashSet<>();
        while (true) {
            for (var part : read(() -> store.list(OutputLayout.rawHourPrefix(minute)))) {
                if (!OutputLayout.isRawPart(part.key()) || seen.contains(part)) {
                    continue;
                }
                Path file = duck.tempFile();
                if (read(() -> store.download(part.key(), file))) {
                    for (byte[] bytes : duck.originals(file, POSTCODE)) {
                        var original = ByteBuffer.wrap(bytes);
                        if (expected.contains(original) && !found.add(original)) {
                            throw new IllegalStateException("The raw archive holds a probe payload twice");
                        }
                    }
                    Files.delete(file);
                    seen.add(part);
                }
            }
            remaining();
            if (found.equals(expected)) {
                return;
            }
            pause();
        }
    }

    /** Bound blocking I/O as well as polling. A late response must never start the next read. */
    private <T> T read(Callable<T> operation) throws Exception {
        remaining();
        var result = reads.submit(operation).get(remaining(), TimeUnit.MILLISECONDS);
        remaining();
        return result;
    }

    private long remaining() throws TimeoutException {
        long left = deadline - time.now();
        if (left <= 0) {
            throw new TimeoutException();
        }
        return left;
    }

    private void sleepUntil(long target) throws InterruptedException, TimeoutException {
        long millis = target - time.now();
        if (millis > 0) {
            time.sleep(Math.min(millis, remaining()));
        }
    }

    private void pause() throws InterruptedException, TimeoutException {
        time.sleep(Math.min(2_000, remaining()));
    }
}
