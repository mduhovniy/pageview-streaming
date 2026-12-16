package io.pageview.common.flink;

import io.pageview.common.PageviewContract;
import io.pageview.common.stream.SourcePosition;

import java.util.Arrays;
import java.util.Objects;

/** A broker delivery. Its identity and arrival clock travel separately from the original JSON bytes. */
public record PageviewEnvelope(SourcePosition position, long arrivalMillis, boolean arrivalTrusted,
                               String eventId, Kind kind, byte[] value) {

    /** Unknown metadata is counted as a contract violation, but the payload still reaches the readers. */
    public enum Kind { VISIT, PROGRESS, UNKNOWN }

    public boolean eventIdValid() {
        return PageviewContract.isUuid(eventId);
    }

    /** Without a valid producer ID we can only recognise a replay at the same source position. */
    public String identity() {
        return eventIdValid() ? eventId : "delivery:" + position.stream() + "/" + position.sequence();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof PageviewEnvelope event && position.equals(event.position)
                && arrivalMillis == event.arrivalMillis && arrivalTrusted == event.arrivalTrusted
                && Objects.equals(eventId, event.eventId) && kind == event.kind && Arrays.equals(value, event.value);
    }

    @Override
    public int hashCode() {
        return position.hashCode();
    }

    /** Keep payloads and event IDs out of logs. */
    @Override
    public String toString() {
        return "PageviewEnvelope{" + position + ", arrival=" + arrivalMillis + ", kind=" + kind + "}";
    }
}
