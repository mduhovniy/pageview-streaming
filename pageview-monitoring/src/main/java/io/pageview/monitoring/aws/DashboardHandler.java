package io.pageview.monitoring.aws;

import io.pageview.common.store.ObjectStore;
import io.pageview.monitoring.snapshot.DashboardRoutes;
import io.pageview.monitoring.snapshot.SnapshotPublisher;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Dashboard function behind the HTTP API (payload format 2.0). Serves {@code GET /} and {@code GET /snapshot} only,
 * reading {@code monitor/latest.json}. Its role can read that one key and nothing else.
 *
 * <p>Handler: {@code io.pageview.monitoring.aws.DashboardHandler::handleRequest}.
 */
public final class DashboardHandler {

    private final ObjectStore store;

    public DashboardHandler() {
        this(MonitorHandler.store(System.getenv()));
    }

    DashboardHandler(ObjectStore store) {
        this.store = store;
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> handleRequest(Map<String, Object> event) {
        Map<String, Object> http = (Map<String, Object>) ((Map<String, Object>) event.getOrDefault("requestContext", Map.of()))
                .getOrDefault("http", Map.of());
        String method = String.valueOf(http.getOrDefault("method", ""));
        String path = String.valueOf(event.getOrDefault("rawPath", ""));
        Object q = event.get("rawQueryString");
        DashboardRoutes.Response r = DashboardRoutes.handle(method, path, q == null ? null : q.toString(),
                () -> store.get(SnapshotPublisher.KEY).map(ObjectStore.StoredObject::body));
        Map<String, Object> headers = new LinkedHashMap<>(r.headers());
        headers.put("Content-Type", r.contentType());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("statusCode", r.status());
        out.put("headers", headers);
        boolean text = r.contentType().startsWith("text/") || r.contentType().startsWith("application/json");
        out.put("isBase64Encoded", !text);
        out.put("body", text ? new String(r.body(), StandardCharsets.UTF_8) : Base64.getEncoder().encodeToString(r.body()));
        return out;
    }
}
