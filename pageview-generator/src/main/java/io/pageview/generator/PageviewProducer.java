package io.pageview.generator;

import io.pageview.common.PageviewContract;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Idempotent producer ({@code acks=all}). Key: {@code user_id}. Header {@code event_id}: the visit's UUID.
 * Progress records carry {@code record_type=progress}, no key and an empty value.
 */
public final class PageviewProducer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PageviewProducer.class);

    private final Producer<byte[], byte[]> producer;
    private final String topic;
    private final GeneratorMetrics metrics;
    private volatile long lastBusinessSendMillis;

    public PageviewProducer(Producer<byte[], byte[]> producer, String topic, GeneratorMetrics metrics) {
        this.producer = producer;
        this.topic = topic;
        this.metrics = metrics;
    }

    public static Producer<byte[], byte[]> kafkaProducer(String bootstrap, Map<String, String> extra) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "pageview-generator");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.putAll(extra);
        return new KafkaProducer<>(p);
    }

    public CompletableFuture<RecordMetadata> sendVisit(Visit v) {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(topic, null,
                Long.toString(v.userId()).getBytes(StandardCharsets.UTF_8), v.value());
        r.headers().add(PageviewContract.HEADER_EVENT_ID, v.eventId().toString().getBytes(StandardCharsets.UTF_8));
        lastBusinessSendMillis = System.currentTimeMillis();
        return send(r, true);
    }

    public CompletableFuture<RecordMetadata> sendProgress() {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(topic, null, null, new byte[0]);
        r.headers().add(PageviewContract.HEADER_RECORD_TYPE,
                PageviewContract.RECORD_TYPE_PROGRESS.getBytes(StandardCharsets.UTF_8));
        return send(r, false);
    }

    private CompletableFuture<RecordMetadata> send(ProducerRecord<byte[], byte[]> r, boolean business) {
        CompletableFuture<RecordMetadata> f = new CompletableFuture<>();
        long start = System.nanoTime();
        Callback done = (md, ex) -> {
            if (ex != null) {
                metrics.sendFailures.increment();
                LOG.warn("send failed business={} reason={}", business, ex.getClass().getSimpleName());
                f.completeExceptionally(ex);
                return;
            }
            metrics.ackLatency.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            metrics.lastAckBrokerMillis.accumulateAndGet(md.timestamp(), Math::max);
            if (business) {
                metrics.sendsAcked.increment();
            } else {
                metrics.progressSent.increment();
            }
            f.complete(md);
        };
        try {
            producer.send(r, done);
        } catch (RuntimeException ex) {
            // Synchronous failures must also complete delayed sends so the bounded drain can finish.
            done.onCompletion(null, ex);
        }
        return f;
    }

    public long lastBusinessSendMillis() {
        return lastBusinessSendMillis;
    }

    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }
}
