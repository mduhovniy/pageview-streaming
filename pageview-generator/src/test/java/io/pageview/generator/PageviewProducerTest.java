package io.pageview.generator;

import io.pageview.common.PageviewContract;
import io.pageview.common.store.InMemoryObjectStore;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PageviewProducerTest {
    @Test
    void failedSendAbortsTheFixture() {
        var kafka = new MockProducer<byte[], byte[]>();
        kafka.sendException = new IllegalStateException("send failed before callback");
        try (var producer = new PageviewProducer(kafka, "pageviews")) {
            var visit = FixturePlan.plan(0, 5000, 1).deliveries().get(0).visit();
            assertThatThrownBy(() -> producer.sendVisit(visit)).isSameAs(kafka.sendException);
        }
    }

    @Test
    void progressAndBusinessRecordsUseTheStreamContract() throws Exception {
        var kafka = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        try (var producer = new PageviewProducer(kafka, "pageviews")) {
            var visit = FixturePlan.plan(0, 5000, 1).deliveries().get(0).visit();
            producer.sendVisit(visit);
            producer.sendProgress();
            var record = kafka.history().get(0);
            assertThat(record.key()).isEqualTo(Long.toString(visit.userId()).getBytes(StandardCharsets.UTF_8));
            assertThat(record.value()).isEqualTo(visit.value());
            assertThat(record.headers().lastHeader(PageviewContract.HEADER_EVENT_ID).value())
                    .isEqualTo(visit.eventId().toString().getBytes(StandardCharsets.UTF_8));
            var progress = kafka.history().get(1);
            assertThat(progress.key()).isNull();
            assertThat(progress.value()).isEmpty();
            assertThat(progress.headers().lastHeader(PageviewContract.HEADER_RECORD_TYPE).value())
                    .isEqualTo(PageviewContract.RECORD_TYPE_PROGRESS.getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void publishingPreservesPastLedgersAndRejectsReusedIds() {
        var store = new InMemoryObjectStore();
        var first = new byte[]{1};
        var second = new byte[]{2};
        GeneratorMain.publish(store, "first", first);
        GeneratorMain.publish(store, "second", second);
        assertThatThrownBy(() -> GeneratorMain.publish(store, "first", second))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.get("fixtures/first.json").orElseThrow().body()).isEqualTo(first);
        assertThat(store.get("fixtures/latest.json").orElseThrow().body()).isEqualTo(second);
    }
}
