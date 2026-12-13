package io.pageview.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Configuration lookup: {@code --key value} arguments first, then the {@code KEY} environment variable, then the
 * Managed Flink runtime properties of group {@value #PROPERTY_GROUP}, then the default. {@code grace.seconds} maps
 * to {@code GRACE_SECONDS} and to the runtime property {@code grace.seconds} or {@code GRACE_SECONDS}.
 */
public final class Settings implements Serializable {

    private final Map<String, String> values;

    private Settings(Map<String, String> values) {
        this.values = values;
    }

    /** Runtime property group read on Managed Flink. Other groups are ignored. */
    public static final String PROPERTY_GROUP = "pageview";

    /** Where Managed Flink places runtime properties; the AWS runtime library reads the same file. */
    public static final Path MANAGED_FLINK_PROPERTIES = Path.of("/etc/flink/application_properties.json");

    public static Settings from(String[] args, Map<String, String> env) {
        return from(args, env, Map.of());
    }

    public static Settings from(String[] args, Map<String, String> env, Map<String, String> runtimeProperties) {
        Map<String, String> merged = new HashMap<>();
        runtimeProperties.forEach((k, v) -> merged.put(normalise(k), v));
        env.forEach((k, v) -> merged.put(normalise(k), v));
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (!a.startsWith("--")) {
                continue;
            }
            String key = a.substring(2);
            String value = "true";
            int eq = key.indexOf('=');
            if (eq >= 0) {
                value = key.substring(eq + 1);
                key = key.substring(0, eq);
            } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                value = args[++i];
            }
            merged.put(normalise(key), value);
        }
        return new Settings(merged);
    }

    public static Settings of(Map<String, String> values) {
        return from(new String[0], values);
    }

    public static Settings fromEnvironment(String[] args) {
        return from(args, System.getenv(), runtimeProperties(MANAGED_FLINK_PROPERTIES));
    }

    /**
     * Reads group {@value #PROPERTY_GROUP} from a Managed Flink properties file
     * ({@code [{"PropertyGroupId": "...", "PropertyMap": {...}}]}). A missing file yields no properties.
     */
    public static Map<String, String> runtimeProperties(Path file) {
        if (!Files.isRegularFile(file)) {
            return Map.of();
        }
        try {
            JsonNode root = new ObjectMapper().readTree(file.toFile());
            Map<String, String> out = new HashMap<>();
            if (root != null && root.isArray()) {
                for (JsonNode group : root) {
                    if (PROPERTY_GROUP.equals(group.path("PropertyGroupId").asText())) {
                        group.path("PropertyMap").properties().forEach(e -> out.put(e.getKey(), e.getValue().asText()));
                    }
                }
            }
            return out;
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read runtime properties " + file, e);
        }
    }

    private static String normalise(String key) {
        return key.trim().toLowerCase(Locale.ROOT).replace('_', '.').replace('-', '.');
    }

    public String get(String key, String defaultValue) {
        String v = values.get(normalise(key));
        return v == null || v.isBlank() ? defaultValue : v.trim();
    }

    public String require(String key) {
        String v = get(key, null);
        if (v == null) {
            throw new IllegalArgumentException("Missing required setting " + key + " (env "
                    + normalise(key).toUpperCase(Locale.ROOT).replace('.', '_') + ")");
        }
        return v;
    }

    public long getLong(String key, long defaultValue) {
        String v = get(key, null);
        return v == null ? defaultValue : Long.parseLong(v);
    }

    public int getInt(String key, int defaultValue) {
        String v = get(key, null);
        return v == null ? defaultValue : Integer.parseInt(v);
    }

    public double getDouble(String key, double defaultValue) {
        String v = get(key, null);
        return v == null ? defaultValue : Double.parseDouble(v);
    }

    public boolean getBoolean(String key, boolean defaultValue) {
        String v = get(key, null);
        return v == null ? defaultValue : Boolean.parseBoolean(v);
    }

    public Duration getSeconds(String key, long defaultSeconds) {
        return Duration.ofMillis(Math.round(getDouble(key, defaultSeconds) * 1000.0));
    }

    /** All settings whose normalised key starts with {@code prefix.}, with the prefix removed. */
    public Map<String, String> withPrefix(String prefix) {
        String p = normalise(prefix) + ".";
        Map<String, String> out = new HashMap<>();
        values.forEach((k, v) -> {
            if (k.startsWith(p)) {
                out.put(k.substring(p.length()), v);
            }
        });
        return out;
    }
}
