package com.customer.events.model;

import lombok.Data;

import java.io.Serializable;
import java.util.Objects;

@Data
public class TimelineEvent implements Serializable, Comparable<TimelineEvent> {
    private static final long serialVersionUID = 1L;

    private String eventType;
    private long timestamp;

    public TimelineEvent() {}

    public TimelineEvent(String eventType, long timestamp) {
        this.eventType = eventType;
        this.timestamp = timestamp;
    }
    @Override
    public int compareTo(TimelineEvent o) {
        // Natural chronological sorting order (oldest to newest)
        return Long.compare(this.timestamp, o.timestamp);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TimelineEvent that = (TimelineEvent) o;
        return timestamp == that.timestamp && Objects.equals(eventType, that.eventType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventType, timestamp);
    }
}
