package com.customer.events.persistence;


import com.customer.events.config.RedisKeys;
import lombok.Getter;
import org.apache.commons.lang3.mutable.MutableBoolean;

import java.io.Serializable;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class PerspectiveContext implements Serializable {
    private static final long serialVersionUID = 1L;

    @Getter
    private final String type;       // PAYER, PAYEE, or DEVICE
    @Getter
    private final String entityId;   // e.g., CIF Number, Merchant ID, Hardware Fingerprint

    // Thread-safe map to store dynamically resolved metrics during the enrichment loop
    @Getter
    private final Map<String, Object> metrics = new ConcurrentHashMap<>();

    // Explicit trigger flag to notify downstream workers if a graph validation path is required
    private final MutableBoolean triggerGraphCheck =
            new  MutableBoolean(false);

    /**
     * Instantiates a clean perspective context block.
     *
     * @param type     The perspective category lens name.
     * @param entityId The unique string core identifier.
     */
    public PerspectiveContext(String type, String entityId) {
        this.type = RedisKeys.lens(type);
        this.entityId = entityId;
    }

    /**
     * Appends a real-time metrics data point (e.g., COUNTERPARTY_NOVELTY, VELOCITY_10M)
     * to the perspective block for context evaluation.
     */
    public void addMetric(String key, Object value) {
        if (key != null && value != null) {
            this.metrics.put(key, value);
        }
    }

    /**
     * Retrieves an active runtime metric data value for pattern verification.
     */
    public Object getMetric(String key) {
        return this.metrics.get(key);
    }

    public boolean isGraphCheckTriggered() {
        return this.triggerGraphCheck.booleanValue();
    }

    public void setTriggerGraphCheck(boolean trigger) {
        this.triggerGraphCheck.setValue(trigger);
    }

    /**
     * Helper utility to generate the explicit unified cache key identifier string.
     * Result Example: "timeline:DEVICE:FINGERPRINT_9988A"
     */
    public String getRedisTimelineKey() {
        return RedisKeys.timeline(this.type, this.entityId);
    }

    @Override
    public String toString() {
        return "PerspectiveContext{" +
                "type='" + type + '\'' +
                ", entityId='" + entityId + '\'' +
                ", metricsCount=" + metrics.size() +
                ", triggerGraphCheck=" + triggerGraphCheck +
                '}';
    }
}
