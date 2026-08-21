package com.customer.events.model;


import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.io.Serializable;
import java.util.List;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class RuleConfig {
    @JsonProperty("rule_id")
    private String ruleId;

    @JsonProperty("name")
    private String name;

    @JsonProperty("target_perspective")
    private String targetPerspective; // e.g., "PAYER", "BENEFICIARY", "DEVICE"

    @JsonProperty("sequence_pattern")
    private List<PatternStep> sequencePattern;

    @JsonProperty("max_total_window_seconds")
    private long maxTotalWindowSeconds;

    @JsonProperty("strict_exclusion_events")
    private List<String> strictExclusionEvents;

    @JsonProperty("volume_counter_cache")
    private VolumeConfig volumeCounterCache;

    @JsonProperty("base_score")
    private double baseScore;

    @JsonProperty("recency_decay")
    private DecayConfig recencyDecay;

    // CONFIGURATION ADVENT EXTENSIONS (Added for dynamic analyst-driven HLL tracking adjustments)
    @JsonProperty("track_distinct_cardinality")
    private boolean trackDistinctCardinality;

    @JsonProperty("cardinality_tracking_key")
    private String cardinalityTrackingKey;

    @JsonProperty("cardinality_lookback_seconds")
    private long cardinalityLookbackSeconds;


    // Inner Helper Class for Step Quantifiers
    // Inner Helper classes remain cleanly matching standard Jackson properties...
    @Data
    public static class PatternStep implements Serializable {
        @JsonProperty("event_type")
        private String eventType;

        @JsonProperty("quantifier")
        private String quantifier; // e.g., "EXACTLY_ONE", "ANYWHERE_FOLLOWING"
    }

    // Inner Helper Class for Recency Multipliers
    @Data
    public static class DecayConfig implements Serializable {
        @JsonProperty("type")
        private String type; // e.g., "EXPONENTIAL"

        @JsonProperty("half_life_seconds")
        private long halfLifeSeconds;

        @JsonProperty("max_score_multiplier")
        private double maxScoreMultiplier;
 }

}

