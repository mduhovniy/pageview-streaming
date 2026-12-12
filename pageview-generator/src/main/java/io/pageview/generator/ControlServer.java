package io.pageview.generator;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

/**
 * {@code GET /metrics} (Prometheus), {@code GET /health}, {@code GET /status}, {@code POST /pause},
 * {@code POST /resume}. Listens only inside the Compose network; no port is published to the host.
 */
final class ControlServer implements AutoCloseable {

    private final HttpServer server;

    ControlServer(int port, GeneratorMetrics metrics, Runnable pause, Runnable resume, Supplier<String> status)
            throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", ex -> reply(ex, 200, metrics.registry.scrape(), "text/plain; version=0.0.4"));
        server.createContext("/health", ex -> reply(ex, 200, "ok\n", "text/plain"));
        server.createContext("/status", ex -> reply(ex, 200, status.get(), "application/json"));
        server.createContext("/pause", ex -> control(ex, pause, status));
        server.createContext("/resume", ex -> control(ex, resume, status));
        server.start();
    }

    private static void control(HttpExchange ex, Runnable action, Supplier<String> status) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            reply(ex, 405, "use POST\n", "text/plain");
            return;
        }
        action.run();
        reply(ex, 200, status.get(), "application/json");
    }

    private static void reply(HttpExchange ex, int code, String body, String type) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", type);
        ex.sendResponseHeaders(code, b.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(b);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
