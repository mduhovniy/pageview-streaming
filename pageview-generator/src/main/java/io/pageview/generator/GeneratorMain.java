package io.pageview.generator;

import io.pageview.common.PageviewContract;
import io.pageview.common.Settings;
import org.apache.kafka.clients.producer.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Entry point. {@code COMMAND=run} (default) produces traffic; {@code COMMAND=topic-init} creates and verifies
 * the topic. Extra Kafka client settings come from {@code KAFKA_PROPERTY_*} variables.
 */
public final class GeneratorMain {

    private static final Logger LOG = LoggerFactory.getLogger(GeneratorMain.class);

    private GeneratorMain() {
    }

    public static void main(String[] args) throws Exception {
        Settings s = Settings.fromEnvironment(args);
        Map<String, String> clientProps = s.withPrefix("kafka.property");
        String command = s.get("command", "run");
        if ("topic-init".equals(command)) {
            TopicInit.run(s, clientProps);
            return;
        }
        GeneratorMetrics metrics = new GeneratorMetrics();
        String topic = s.get("kafka.topic", PageviewContract.TOPIC);
        try (Producer<byte[], byte[]> kp = PageviewProducer.kafkaProducer(s.require("kafka.bootstrap.servers"), clientProps);
             PageviewProducer producer = new PageviewProducer(kp, topic, metrics)) {
            Generator generator = new Generator(s, metrics, producer);
            try (ControlServer ignored = new ControlServer(s.getInt("metrics.port", 9400), metrics,
                    generator::pause, generator::resume, generator::status)) {
                CountDownLatch stop = new CountDownLatch(1);
                Runtime.getRuntime().addShutdownHook(new Thread(stop::countDown, "shutdown"));
                generator.run();
                if (s.getBoolean("idle.after.completion", false)) {
                    LOG.info("bounded run finished; idling with metrics and heartbeat until stopped");
                    stop.await();
                }
                generator.shutdown();
                producer.flush();
            }
        }
    }
}
