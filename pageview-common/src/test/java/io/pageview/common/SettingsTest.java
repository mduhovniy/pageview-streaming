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

    @org.junit.jupiter.api.Test
    void managedFlinkRuntimePropertiesAreTheLowestPrecedence(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        java.nio.file.Path file = dir.resolve("application_properties.json");
        java.nio.file.Files.writeString(file, "[{\"PropertyGroupId\":\"pageview\",\"PropertyMap\":"
                + "{\"GRACE_SECONDS\":\"7\",\"stream.backend\":\"kinesis\",\"TPS\":\"3\"}},"
                + "{\"PropertyGroupId\":\"other\",\"PropertyMap\":{\"TPS\":\"9\"}}]");
        var props = Settings.runtimeProperties(file);
        assertThat(props).containsEntry("TPS", "3").doesNotContainValue("9");
        Settings s = Settings.from(new String[0], java.util.Map.of("TPS", "5"), props);
        assertThat(s.get("tps", null)).isEqualTo("5");
        assertThat(s.get("grace.seconds", null)).isEqualTo("7");
        assertThat(s.get("stream.backend", null)).isEqualTo("kinesis");
        assertThat(Settings.runtimeProperties(dir.resolve("missing.json"))).isEmpty();
    }
}
