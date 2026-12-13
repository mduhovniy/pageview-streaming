package io.pageview.common.flink;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class KinesisReadPacingTest {
    @Test
    void sdkPacesConsecutiveSuccessfulReadsFromABusyShard() throws Exception {
        var times = new CopyOnWriteArrayList<Long>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            times.add(System.nanoTime());
            exchange.getRequestBody().readAllBytes();
            // Match the SDK's wire protocol. Both responses encode one nonempty record batch.
            String type = exchange.getRequestHeaders().getFirst("Content-Type");
            byte[] payload = type.contains("cbor")
                    ? java.util.HexFormat.of().parseHex("a1675265636f72647381a0")
                    : "{\"Records\":[{}]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", type);
            exchange.sendResponseHeaders(200, payload.length);
            try (var out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });
        server.start();
        try (var client = KinesisClient.builder().credentialsProvider(AnonymousCredentialsProvider.create())
                .region(Region.EU_WEST_1).httpClientBuilder(UrlConnectionHttpClient.builder())
                .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort())).build()) {
            for (int i = 0; i < 4; i++) {
                assertThat(client.getRecords(b -> b.shardIterator("test")).records()).hasSize(1);
            }
            assertThat(times).hasSize(4);
            // Ignore first-request HTTP initialization. Two subsequent intervals should take a second.
            assertThat(TimeUnit.NANOSECONDS.toMillis(times.get(3) - times.get(1))).isGreaterThanOrEqualTo(900);
        } finally {
            server.stop(0);
        }
    }
}
