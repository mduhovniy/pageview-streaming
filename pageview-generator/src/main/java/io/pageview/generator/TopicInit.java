package io.pageview.generator;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Creates or verifies the topic, then round-trips one progress record to prove the header survives and the
 * broker stamps LogAppendTime. Exits non-zero on any mismatch.
 */
public final class TopicInit {

    private static final Logger LOG = LoggerFactory.getLogger(TopicInit.class);
    static final String TIMESTAMP_TYPE = "message.timestamp.type";
    static final String LOG_APPEND_TIME = "LogAppendTime";

    private TopicInit() {
    }

    public static void run(Settings s, Map<String, String> clientProps) throws Exception {
        String bootstrap = s.require("kafka.bootstrap.servers");
        String topic = s.get("kafka.topic", PageviewContract.TOPIC);
        int partitions = s.getInt("topic.partitions", 1);
        short replication = (short) s.getInt("topic.replication.factor", 1);
        String retentionMs = s.get("topic.retention.ms", Long.toString(Duration.ofDays(7).toMillis()));

        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.putAll(clientProps);
        try (Admin admin = Admin.create(p)) {
            try {
                NewTopic nt = new NewTopic(topic, partitions, replication)
                        .configs(Map.of(TIMESTAMP_TYPE, LOG_APPEND_TIME, "retention.ms", retentionMs));
                admin.createTopics(List.of(nt)).all().get(30, TimeUnit.SECONDS);
                LOG.info("created topic {} partitions={} replication={}", topic, partitions, replication);
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw e;
                }
                LOG.info("topic {} exists, verifying", topic);
            }
            TopicDescription d = admin.describeTopics(Set.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS).get(topic);
            if (d.partitions().size() != partitions) {
                throw new IllegalStateException("Topic " + topic + " has " + d.partitions().size()
                        + " partitions, expected " + partitions + ". Recreate it for a clean run.");
            }
            ConfigResource res = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Config cfg = admin.describeConfigs(Set.of(res)).all().get(30, TimeUnit.SECONDS).get(res);
            ConfigEntry ts = cfg.get(TIMESTAMP_TYPE);
            if (ts == null || !LOG_APPEND_TIME.equals(ts.value())) {
                LOG.warn("topic {} has {}={}, switching to {}", topic, TIMESTAMP_TYPE, ts == null ? null : ts.value(),
                        LOG_APPEND_TIME);
                admin.incrementalAlterConfigs(Map.of(res, List.of(new AlterConfigOp(
                        new ConfigEntry(TIMESTAMP_TYPE, LOG_APPEND_TIME), AlterConfigOp.OpType.SET))))
                        .all().get(30, TimeUnit.SECONDS);
            }
        }
        probe(bootstrap, topic, clientProps);
    }

    private static void probe(String bootstrap, String topic, Map<String, String> clientProps) throws Exception {
        RecordMetadata md;
        try (var producer = new PageviewProducer(PageviewProducer.kafkaProducer(bootstrap, clientProps), topic)) {
            md = producer.sendProgress();
        }

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        c.putAll(clientProps);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(c)) {
            TopicPartition tp = new TopicPartition(topic, md.partition());
            consumer.assign(List.of(tp));
            consumer.seek(tp, md.offset());
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(500))) {
                    if (r.offset() != md.offset()) {
                        continue;
                    }
                    var type = r.headers().lastHeader(PageviewContract.HEADER_RECORD_TYPE);
                    boolean header = type != null && PageviewContract.RECORD_TYPE_PROGRESS.equals(
                            new String(type.value(), StandardCharsets.UTF_8));
                    if (r.timestampType() != TimestampType.LOG_APPEND_TIME || !header) {
                        throw new IllegalStateException("Probe read back with timestampType=" + r.timestampType()
                                + " header=" + header);
                    }
                    LOG.info("probe ok: offset={} timestampType={} brokerTimestamp={}", r.offset(), r.timestampType(),
                            r.timestamp());
                    return;
                }
            }
        }
        throw new IllegalStateException("Probe record not read back within 30 s");
    }
}
