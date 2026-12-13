package io.pageview.generator;

import org.apache.kafka.clients.producer.MockProducer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PageviewProducerTest {

    @Test
    void synchronousKafkaFailureCompletesTheSendAndCountsItOnce() {
        var kafka = new MockProducer<byte[], byte[]>();
        kafka.sendException = new IllegalStateException("send failed before callback");
        var metrics = new GeneratorMetrics();
        try (var producer = new PageviewProducer(kafka, "pageviews", metrics)) {
            var send = producer.sendVisit(new VisitFactory(1).next(1_765_533_882L));
            assertThat(send).isCompletedExceptionally();
            assertThat(metrics.sendFailures.count()).isEqualTo(1);
            assertThat(metrics.sendsAcked.count()).isZero();
        } finally {
            metrics.registry.close();
        }
    }
}
