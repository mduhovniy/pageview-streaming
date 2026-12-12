package io.pageview.common;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SettingsTest {

    @Test
    void argumentsOverrideEnvironment() {
        Settings s = Settings.from(new String[]{"--grace.seconds", "7", "--flag"},
                Map.of("GRACE_SECONDS", "5", "KAFKA_PROPERTY_SECURITY_PROTOCOL", "SASL_SSL"));
        assertThat(s.getLong("grace.seconds", 0)).isEqualTo(7);
        assertThat(s.getBoolean("flag", false)).isTrue();
        assertThat(s.getSeconds("grace.seconds", 1).toMillis()).isEqualTo(7000);
        assertThat(s.withPrefix("kafka.property")).containsEntry("security.protocol", "SASL_SSL");
    }

    @Test
    void fractionalSeconds() {
        assertThat(Settings.of(Map.of("GRACE_SECONDS", "4.999")).getSeconds("grace.seconds", 5).toMillis()).isEqualTo(4999);
    }
}
