package io.pageview.common;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/** Compose supplies environment variables. Managed Flink supplies the pageview property group. */
public final class Settings {
    private static final Path PROPERTIES = Path.of("/etc/flink/application_properties.json");
    private final Map<String, String> values = new HashMap<>();

    private Settings() {}

    public static Settings of(Map<String, String> values) {
        var settings = new Settings();
        values.forEach((k, v) -> settings.values.put(key(k), v));
        return settings;
    }

    public static Settings fromEnvironment() {
        Settings settings = new Settings();
        if (Files.isRegularFile(PROPERTIES)) {
            try {
                for (var group : new ObjectMapper().readTree(PROPERTIES.toFile())) {
                    if ("pageview".equals(group.path("PropertyGroupId").asText())) {
                        group.path("PropertyMap").properties().forEach(e -> settings.values.put(key(e.getKey()), e.getValue().asText()));
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot read " + PROPERTIES, e);
            }
        }
        System.getenv().forEach((k, v) -> settings.values.put(key(k), v));
        return settings;
    }

    private static String key(String name) {
        return name.toUpperCase(Locale.ROOT).replace('.', '_').replace('-', '_');
    }

    public String get(String name, String fallback) {
        String value = values.get(key(name));
        return value == null || value.isBlank() ? fallback : value.strip();
    }

    public String require(String name) {
        String value = get(name, null);
        if (value == null) {
            throw new IllegalArgumentException("Missing " + key(name));
        }
        return value;
    }

    public long getLong(String name, long fallback) {
        return Long.parseLong(get(name, Long.toString(fallback)));
    }

    public int getInt(String name, int fallback) {
        return Integer.parseInt(get(name, Integer.toString(fallback)));
    }

    public double getDouble(String name, double fallback) {
        return Double.parseDouble(get(name, Double.toString(fallback)));
    }

    public boolean getBoolean(String name, boolean fallback) {
        return Boolean.parseBoolean(get(name, Boolean.toString(fallback)));
    }

    public Duration getSeconds(String name, long fallback) {
        return Duration.ofMillis(Math.round(getDouble(name, fallback) * 1000));
    }
}
