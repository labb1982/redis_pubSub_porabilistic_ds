package com.customer.events.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class VolumeConfig {

    // Getters and Setters
    @JsonProperty("lookback_window_seconds")
    private long lookbackWindowSeconds;

    @JsonProperty("max_allowed_total_events")
    private long maxAllowedTotalEvents;

    @JsonProperty("max_filler_to_signal_ratio")
    private double maxFillerToSignalRatio;

    @JsonProperty("score_amplification_multiplier")
    private double scoreAmplificationMultiplier;

}
