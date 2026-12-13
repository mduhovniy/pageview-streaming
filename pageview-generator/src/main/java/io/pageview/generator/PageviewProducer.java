package io.pageview.generator;

import io.pageview.common.PageviewContract;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Idempotent producer ({@code acks=all}). Key: {@code user_id}. Header {@code event_id}: the visit's UUID.
 * Progress records carry {@code record_type=progress}, no key and an empty value.
 */
public final class PageviewProducer implements AutoCloseable {
    private final Producer<byte[], byte[]> producer;
    private final String topic;

    public PageviewProducer(Producer<byte[], byte[]> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    public static Producer<byte[], byte[]> kafkaProducer(String bootstrap, Map<String, String> extra) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "pageview-fixture");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.putAll(extra);
        return new KafkaProducer<>(p);
    }

    public RecordMetadata sendVisit(Visit v) throws InterruptedException, ExecutionException, TimeoutException {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(topic, null,
                Long.toString(v.userId()).getBytes(StandardCharsets.UTF_8), v.value());
        r.headers().add(PageviewContract.HEADER_EVENT_ID, v.eventId().toString().getBytes(StandardCharsets.UTF_8));
        return producer.send(r).get(30, TimeUnit.SECONDS);
    }

    public RecordMetadata sendProgress() throws InterruptedException, ExecutionException, TimeoutException {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(topic, null, null, new byte[0]);
        r.headers().add(PageviewContract.HEADER_RECORD_TYPE,
                PageviewContract.RECORD_TYPE_PROGRESS.getBytes(StandardCharsets.UTF_8));
        return producer.send(r).get(30, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
        producer.close();
    }
}
