package io.pageview.generator.stream;

/** The generator never changes the payload after serialization. Duplicate sends reuse this visit. */
public record Visit(String eventId, byte[] value, boolean late, boolean duplicate) {
    @Override
    public String toString() {
        return "Visit{late=" + late + ", duplicate=" + duplicate + "}";
    }
}
