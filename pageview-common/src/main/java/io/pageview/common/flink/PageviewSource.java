package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Map;
import java.util.Properties;

/**
 * Builds the Kafka source used by both jobs.
 *
 * <p>Stream time is <b>broker append time</b>, not the payload timestamp. On a single partition with
 * LogAppendTime that clock only moves forward, so the watermark is simply the latest append seen (including
 * progress records). Deadlines therefore stay stable across consumer pauses and checkpoint restores.
 */
public final class PageviewSource {

    private PageviewSource() {
    }

    public static KafkaSource<KafkaEnvelope> kafkaSource(Settings s, String defaultGroup) {
        KafkaSourceBuilder<KafkaEnvelope> b = KafkaSource.<KafkaEnvelope>builder()
                .setBootstrapServers(s.require("kafka.bootstrap.servers"))
                .setTopics(s.get("kafka.topic", PageviewContract.TOPIC))
                .setGroupId(s.get("kafka.group.id", defaultGroup))
                // A fresh job (no checkpoint) starts from its group's committed offsets, else the earliest record.
                // A restored job always uses the offsets in its checkpoint or savepoint.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setDeserializer(new EnvelopeDeserializer());
        Properties props = new Properties();
        // Pass through extra client settings, e.g. KAFKA_PROPERTY_SECURITY_PROTOCOL=SASL_SSL for MSK IAM.
        for (Map.Entry<String, String> e : s.withPrefix("kafka.property").entrySet()) {
            props.setProperty(e.getKey(), e.getValue());
        }
        b.setProperties(props);
        return b.build();
    }

    /** Watermarks follow broker append time; progress records advance them and are filtered out downstream. */
    public static WatermarkStrategy<KafkaEnvelope> brokerTimeWatermarks() {
        return WatermarkStrategy.<KafkaEnvelope>forMonotonousTimestamps()
                .withTimestampAssigner((e, recordTs) -> e.brokerTimestamp);
    }

    /** Source plus a filter that drops progress records after they have advanced stream time. */
    public static SingleOutputStreamOperator<KafkaEnvelope> businessRecords(
            StreamExecutionEnvironment env, Settings s, String defaultGroup) {
        return env.fromSource(kafkaSource(s, defaultGroup), brokerTimeWatermarks(), "kafka-pageviews")
                .uid("kafka-source")
                .name("Kafka pageviews (broker time)")
                .setParallelism(1)
                .filter(new ProgressFilter())
                .uid("drop-progress")
                .name("Drop progress records");
    }
}
