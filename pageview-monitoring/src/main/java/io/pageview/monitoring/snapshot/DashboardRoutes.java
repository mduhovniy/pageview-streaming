package io.pageview.monitoring.snapshot;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The read-only HTTP contract shared by the laptop listener and the AWS dashboard function: {@code GET /} returns
 * the self-contained page, {@code GET /snapshot} the sanitized snapshot. Anything else is rejected: other paths,
 * any query string, other methods. There is no input that reaches storage, SQL or job controls.
 */
public final class DashboardRoutes {

    public record Response(int status, String contentType, byte[] body, Map<String, String> headers) {
    }

    /** Supplies the current snapshot bytes; empty when none has been published yet. */
    public interface SnapshotSupplier {
        Optional<byte[]> snapshot() throws Exception;
    }

    public static final int MAX_SNAPSHOT_BYTES = 256 * 1024;
    private static final byte[] PAGE = loadPage();
    private static final String CSP = "default-src 'none'; script-src 'sha256-" + scriptHash(PAGE) + "'; "
            + "style-src 'unsafe-inline'; connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; "
            + "frame-ancestors 'none'";

    private DashboardRoutes() {
    }

    public static Response handle(String method, String path, String rawQuery, SnapshotSupplier snapshots) {
        if (!"GET".equals(method) && !"HEAD".equals(method)) {
            return text(405, "method not allowed", Map.of("Allow", "GET, HEAD"));
        }
        if (rawQuery != null && !rawQuery.isEmpty()) {
            return text(400, "query parameters are not accepted", Map.of());
        }
        if ("/".equals(path)) {
            return withHead(method, new Response(200, "text/html; charset=utf-8", PAGE, headers(CSP)));
        }
        if ("/snapshot".equals(path)) {
            try {
                Optional<byte[]> s = snapshots.snapshot();
                if (s.isEmpty()) {
                    return text(503, "no snapshot yet", Map.of("Retry-After", "15"));
                }
                if (s.get().length > MAX_SNAPSHOT_BYTES) {
                    return text(502, "snapshot too large", Map.of());
                }
                return withHead(method, new Response(200, "application/json", s.get(), headers("default-src 'none'")));
            } catch (Exception e) {
                // Never echo internal errors, keys or stack traces.
                return text(503, "snapshot unavailable", Map.of("Retry-After", "15"));
            }
        }
        return text(404, "not found", Map.of());
    }

    private static Response withHead(String method, Response r) {
        return "HEAD".equals(method) ? new Response(r.status(), r.contentType(), new byte[0], r.headers()) : r;
    }

    private static Map<String, String> headers(String csp) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put("Cache-Control", "no-store");
        h.put("Content-Security-Policy", csp);
        h.put("X-Content-Type-Options", "nosniff");
        h.put("Referrer-Policy", "no-referrer");
        h.put("Cross-Origin-Resource-Policy", "same-origin");
        return h;
    }

    private static Response text(int status, String message, Map<String, String> extra) {
        Map<String, String> h = headers("default-src 'none'");
        h.putAll(extra);
        return new Response(status, "text/plain; charset=utf-8", (message + "\n").getBytes(StandardCharsets.UTF_8), h);
    }

    static byte[] page() {
        return PAGE.clone();
    }

    private static byte[] loadPage() {
        try (InputStream in = DashboardRoutes.class.getResourceAsStream("/io/pageview/monitoring/dashboard/index.html")) {
            if (in == null) {
                throw new IllegalStateException("dashboard page missing from the package");
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** CSP hash of the page's single inline script, so no other script can run. */
    static String scriptHash(byte[] page) {
        Matcher m = Pattern.compile("<script>(.*?)</script>", Pattern.DOTALL).matcher(new String(page, StandardCharsets.UTF_8));
        if (!m.find()) {
            throw new IllegalStateException("dashboard page has no inline script");
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(m.group(1).getBytes(StandardCharsets.UTF_8));
            return Base64.getEncoder().encodeToString(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
