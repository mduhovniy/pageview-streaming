package io.pageview.monitoring.snapshot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class DashboardRoutesTest {

    private static final byte[] SNAP = "{\"schema\":1}".getBytes(StandardCharsets.UTF_8);
    private final DashboardRoutes.SnapshotSupplier ok = () -> Optional.of(SNAP);

    @Test
    void pageIsServedWithAStrictPolicy() {
        DashboardRoutes.Response r = DashboardRoutes.handle("GET", "/", null, ok);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.contentType()).startsWith("text/html");
        String csp = r.headers().get("Content-Security-Policy");
        assertThat(csp).contains("default-src 'none'", "script-src 'sha256-", "connect-src 'self'", "frame-ancestors 'none'")
                .doesNotContain("unsafe-eval").doesNotContain("script-src 'unsafe-inline'");
        assertThat(r.headers()).containsEntry("Cache-Control", "no-store").containsEntry("X-Content-Type-Options", "nosniff");
    }

    @Test
    void pageHasNoExternalResources() {
        // The SVG namespace is an identifier, never fetched.
        String page = new String(DashboardRoutes.page(), StandardCharsets.UTF_8).replace("\"http://www.w3.org/2000/svg\"", "");
        assertThat(page).doesNotContain("http://", "https://", "src=\"", "innerHTML", "eval(")
                .contains("<script>").contains("textContent");
        assertThat(page).contains("id=\"window\"", "s.lookback_minutes", "id=\"leaderWindow\"");
        assertThat(page.split("<script>").length).isEqualTo(2);
    }

    @Test
    void snapshotIsServedAsJson() {
        DashboardRoutes.Response r = DashboardRoutes.handle("GET", "/snapshot", null, ok);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.contentType()).isEqualTo("application/json");
        assertThat(r.body()).isEqualTo(SNAP);
    }

    @ParameterizedTest
    @CsvSource({"POST,/,,405", "PUT,/snapshot,,405", "DELETE,/,,405", "GET,/snapshot,minute=1,400", "GET,/,x,400",
            "GET,/agg/year=2026,,404", "GET,/snapshot/,,404", "GET,/../monitor/latest.json,,404", "GET,/metrics,,404",
            "GET,/index.html,,404"})
    void everythingElseIsRejected(String method, String path, String query, int status) {
        assertThat(DashboardRoutes.handle(method, path, query, ok).status()).isEqualTo(status);
    }

    @Test
    void missingOrFailingSnapshotDoesNotLeakDetails() {
        assertThat(DashboardRoutes.handle("GET", "/snapshot", null, Optional::empty).status()).isEqualTo(503);
        DashboardRoutes.Response r = DashboardRoutes.handle("GET", "/snapshot", null, () -> {
            throw new IllegalStateException("s3://bucket/monitor/latest.json AccessDenied arn:aws:iam::123");
        });
        assertThat(r.status()).isEqualTo(503);
        assertThat(new String(r.body(), StandardCharsets.UTF_8)).doesNotContain("bucket", "arn", "AccessDenied");
    }

    @Test
    void oversizedSnapshotIsRefused() {
        byte[] big = new byte[DashboardRoutes.MAX_SNAPSHOT_BYTES + 1];
        assertThat(DashboardRoutes.handle("GET", "/snapshot", null, () -> Optional.of(big)).status()).isEqualTo(502);
    }
}
