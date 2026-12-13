package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

/**
 * Writes the interview fixture to a real Kafka topic for integration tests. The test topic uses CreateTime with
 * explicit record timestamps, which stand in for broker append times so the run is deterministic.
 */
public final class KafkaFixture {

    public static final String A = UUID.randomUUID().toString();

    private KafkaFixture() {
    }

    public static void createTopic(String bootstrap, String topic) throws Exception {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(p)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)
                    .configs(Map.of("message.timestamp.type", "CreateTime")))).all().get();
        }
    }

    public static KafkaProducer<byte[], byte[]> producer(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(p);
    }

    /** Interview fixture for minute 2026-12-12T10:04, plus one malformed value, then progress past the cutoff. */
    public static void produceInterviewFixture(String bootstrap, String topic) {
        String ab = Envelopes.json(9_000_001, "SW19", Envelopes.t("2026-12-12T10:04:42Z") / 1000);
        try (var producer = producer(bootstrap)) {
            send(producer, topic, "2026-12-12T10:04:42Z", A, ab);                                     // A
            send(producer, topic, "2026-12-12T10:04:43Z", A, ab);                                     // A resend
            send(producer, topic, "2026-12-12T10:04:44Z", UUID.randomUUID().toString(), ab);          // B
            progress(producer, topic, "2026-12-12T10:04:50Z");
            send(producer, topic, "2026-12-12T10:04:57Z", UUID.randomUUID().toString(),
                    Envelopes.json(9_000_002, "EC2", Envelopes.t("2026-12-12T10:04:57Z") / 1000));     // C
            send(producer, topic, "2026-12-12T10:05:03Z", UUID.randomUUID().toString(),
                    Envelopes.json(9_000_003, "SW19", Envelopes.t("2026-12-12T10:04:58Z") / 1000));    // D
            send(producer, topic, "2026-12-12T10:05:07Z", UUID.randomUUID().toString(),
                    Envelopes.json(9_000_004, "SW19", Envelopes.t("2026-12-12T10:04:59Z") / 1000));    // E late
            send(producer, topic, "2026-12-12T10:05:08Z", UUID.randomUUID().toString(), "not json");   // invalid
            for (int s = 10; s <= 20; s++) {
                progress(producer, topic, "2026-12-12T10:05:" + s + "Z");
            }
            producer.flush();
        }
    }

    public static void send(KafkaProducer<byte[], byte[]> producer, String topic, String brokerIso, String id,
                            String value) {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(topic, 0, Envelopes.t(brokerIso),
                "k".getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8));
        r.headers().add(PageviewContract.HEADER_EVENT_ID, id.getBytes(StandardCharsets.UTF_8));
        producer.send(r);
    }

    public static void progress(KafkaProducer<byte[], byte[]> producer, String topic, String brokerIso) {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(topic, 0, Envelopes.t(brokerIso), null, new byte[0]);
        r.headers().add(PageviewContract.HEADER_RECORD_TYPE,
                PageviewContract.RECORD_TYPE_PROGRESS.getBytes(StandardCharsets.UTF_8));
        producer.send(r);
    }
}
