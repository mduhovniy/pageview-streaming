package io.pageview.common;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Configuration lookup: {@code --key value} arguments first, then the {@code KEY} environment variable,
 * then the default. {@code grace.seconds} maps to {@code GRACE_SECONDS}.
 */
public final class Settings implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Map<String, String> values;

    private Settings(Map<String, String> values) {
        this.values = values;
    }

    public static Settings from(String[] args, Map<String, String> env) {
        Map<String, String> merged = new HashMap<>();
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
        return from(args, System.getenv());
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
