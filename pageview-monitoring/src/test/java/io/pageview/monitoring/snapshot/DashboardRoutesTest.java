package io.pageview.monitoring.snapshot;

import org.junit.jupiter.api.Test;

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
    void missingOrFailingSnapshotDoesNotLeakDetails() {
        assertThat(DashboardRoutes.handle("GET", "/snapshot", null, Optional::empty).status()).isEqualTo(503);
        DashboardRoutes.Response r = DashboardRoutes.handle("GET", "/snapshot", null, () -> {
            throw new IllegalStateException("s3://bucket/monitor/latest.json AccessDenied arn:aws:iam::123");
        });
        assertThat(r.status()).isEqualTo(503);
        assertThat(new String(r.body(), StandardCharsets.UTF_8)).doesNotContain("bucket", "arn", "AccessDenied");
    }
}
