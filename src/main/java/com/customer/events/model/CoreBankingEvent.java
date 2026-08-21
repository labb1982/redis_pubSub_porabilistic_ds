package com.customer.events.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class CoreBankingEvent {

    // Getters and Setters
    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("event_timestamp")
    private long eventTimestamp;

    @JsonProperty("payer_cif")
    private String payerCif;

    @JsonProperty("beneficiary_cif")
    private String beneficiaryCif;

    @JsonProperty("device_fingerprint")
    private String deviceFingerprint;

    @JsonProperty("counterparty_id")
    private String counterpartyId;

    // Thread-safe map to hold scores accumulated across multiple rule evaluations
    private final Map<String, Double> ruleScores = new ConcurrentHashMap<>();

    // Add this field and getter/setter to your existing CoreBankingEvent.java
    @JsonProperty("payload")
    private String payload; // Holds the arbitrary JSON string
    // (e.g., {"new_limit":50000, "sim_carrier":"Airtel"})


    public void addScore(String ruleId, double score) {
        this.ruleScores.put(ruleId, score);
    }

    public double getTotalCompositeScore() {
        // Enforce an absolute risk ceiling capped at 100.0
        return Math.min(100.0, ruleScores.values().stream().mapToDouble(Double::doubleValue).sum());
    }
}

