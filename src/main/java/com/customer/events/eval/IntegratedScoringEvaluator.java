package com.customer.events.eval;


import com.customer.events.model.CoreBankingEvent;
import com.customer.events.model.RuleConfig;
import com.customer.events.model.RuleConfig.DecayConfig;
import com.customer.events.model.RuleConfig.PatternStep;
import com.customer.events.model.TimelineEvent;
import com.customer.events.model.VolumeConfig;

import java.util.ArrayList;
import java.util.List;

public class IntegratedScoringEvaluator {

    /**
     * Evaluates a multi-perspective rule combining non-contiguous pattern step quantifiers,
     * exponential time decay, and volumetric counter cache analysis under a 100ms SLA.
     */
    public double evaluateIntegratedRule(RuleConfig rule, List<TimelineEvent> rawTimeline,
                                         CoreBankingEvent currentEvent, long totalRedisEventCount) {

        // 1. Enforce strict exclusion breakers. If an exclusion event exists anywhere in history, abort.
        List<String> exclusions = rule.getStrictExclusionEvents();
        if (exclusions != null && !exclusions.isEmpty()) {
            for (TimelineEvent e : rawTimeline) {
                if (exclusions.contains(e.getEventType())) {
                    return 0.0;
                }
            }
        }

        // 2. Run the advanced Quantifier-Aware Pattern State Machine
        double basePatternScore = evaluateQuantifierPattern(rule, rawTimeline, currentEvent);

        // If the sequence pattern structure or quantifier constraints are not met, exit early
        if (basePatternScore == 0.0) {
            return 0.0;
        }

        // 3. Evaluate Volumetric Sliding-Window Flood Control
        VolumeConfig volConfig = rule.getVolumeCounterCache();
        if (volConfig != null && rule.getSequencePattern() != null) {
            long signalCount = rule.getSequencePattern().size();
            long totalCount = Math.max(signalCount, totalRedisEventCount);
            long fillerCount = totalCount - signalCount;

            // Compute the real-time noise-to-signal ratio
            double actualRatio = (double) fillerCount / signalCount;

            boolean thresholdBreached = totalRedisEventCount > volConfig.getMaxAllowedTotalEvents();
            boolean ratioBreached = actualRatio > volConfig.getMaxFillerToSignalRatio();

            // 4. Apply Score Amplification if noise-flooding thresholds are breached
            if (thresholdBreached || ratioBreached) {
                basePatternScore *= volConfig.getScoreAmplificationMultiplier();
            }
        }

        // 5. Absolute system safety ceiling. Never return a threat score higher than 100.0
        return Math.min(100.0, basePatternScore);
    }

    private double evaluateQuantifierPattern(RuleConfig rule, List<TimelineEvent> rawTimeline,
                                             CoreBankingEvent currentEvent) {

        if (rule.getSequencePattern() == null || rule.getSequencePattern().isEmpty()) {
            return 0.0;
        }

        List<PatternStep> pattern = rule.getSequencePattern();

        // Safety Optimization: The incoming event must match the final step of the pattern to evaluate.
        String finalRequiredEvent = pattern.getLast().getEventType();
        if (!currentEvent.getEventType().equals(finalRequiredEvent)) {
            return 0.0;
        }

        // Distill historical events down to only the types relevant to this rule
        List<String> targetEventTypes = pattern.stream()
                .map(PatternStep::getEventType)
                .toList();

        List<TimelineEvent> distilledTimeline = new ArrayList<>();
        for (TimelineEvent e : rawTimeline) {
            if (targetEventTypes.contains(e.getEventType())) {
                distilledTimeline.add(e);
            }
        }

        // Append the current inbound banking action as the sequence anchor
        TimelineEvent anchorEvent = new TimelineEvent(currentEvent.getEventType(), currentEvent.getEventTimestamp());
        distilledTimeline.add(anchorEvent);

        // Pointer state arrays
        int patternPointer = 0;
        long[] matchedTimestamps = new long[pattern.size()];
        TimelineEvent lastMatchedEvent = null;

        // Iterate chronologically through the distilled timeline
        for (int i = 0; i < distilledTimeline.size(); i++) {
            TimelineEvent historicalEvent = distilledTimeline.get(i);
            PatternStep currentTargetStep = pattern.get(patternPointer);

            if (historicalEvent.getEventType().equals(currentTargetStep.getEventType())) {
                String quantifier = currentTargetStep.getQuantifier();

                // Quantifier 1: EXACTLY_ONE (Typically handles the rule's initial anchor trigger)
                if ("EXACTLY_ONE".equals(quantifier) && patternPointer == 0) {
                    // Look backward into history to ensure this isn't a repeated duplicate event in the cache
                    if (isDuplicateAnchorFound(distilledTimeline, i, historicalEvent.getEventType())) {
                        continue; // Skip initialization if a prior instance exists in this sliding window
                    }
                }

                // Quantifier 2: IMMEDIATELY_FOLLOWING (Strict contiguous constraint)
                if ("IMMEDIATELY_FOLLOWING".equals(quantifier) && patternPointer > 0) {
                    // Check if the current event position matches the immediate next entry in the raw timeline
                    int rawIndexGap = getRawTimelineIndexGap(rawTimeline, historicalEvent, lastMatchedEvent);
                    if (rawIndexGap > 1) {
                        return 0.0; // Interleaved filler event found where a strict step transition was expected -> Abort
                    }
                }

                // Quantifier 3: ANYWHERE_FOLLOWING (Default Non-Contiguous behavior)
                // Handled natively by allowing execution loop progression regardless of timeline gap index values

                // Track step validation metrics
                matchedTimestamps[patternPointer] = historicalEvent.getTimestamp();
                lastMatchedEvent = historicalEvent;
                patternPointer++;

                // If pointer reaches pattern size boundary, sequence evaluation has successfully resolved
                if (patternPointer == pattern.size()) {
                    break;
                }
            }
        }

        // Abort if the pointer matrix fails to satisfy every sequential token step
        if (patternPointer < pattern.size()) {
            return 0.0;
        }

        // Validate complete sequence execution length limits
        long totalWindowSeconds = (matchedTimestamps[matchedTimestamps.length - 1] - matchedTimestamps[0]) / 1000;
        if (totalWindowSeconds > rule.getMaxTotalWindowSeconds()) {
            return 0.0;
        }

        // 6. Compute Dynamic Time-Decay Multiplier (Supporting EXPONENTIAL and LINEAR models)
        DecayConfig decay = rule.getRecencyDecay();
        if (decay != null) {
            String type = decay.getType();
            long windowCap = rule.getMaxTotalWindowSeconds();
            double maxMultiplier = decay.getMaxScoreMultiplier();

            if (windowCap > 0 && maxMultiplier > 1.0) {

                // Path A: EXPONENTIAL DECAY (Rapid drop-off, long trailing edge)
                if ("EXPONENTIAL".equals(type)) {
                    long halfLifeSec = decay.getHalfLifeSeconds();
                    if (halfLifeSec > 0) {
                        double lambda = Math.log(2) / halfLifeSec;
                        double scale = Math.exp(-lambda * totalWindowSeconds);

                        double multiplier = 1.0 + ((maxMultiplier - 1.0) * scale);
                        return rule.getBaseScore() * multiplier;
                    }
                }

                // Path B: LINEAR DECAY (Steady, fixed-rate drop down to the baseline)
                else if ("LINEAR".equals(type)) {
                    // Calculate how far along the sequence is within the maximum allowed window
                    double multiplier = getMultiplier(totalWindowSeconds, windowCap, maxMultiplier);

                    return rule.getBaseScore() * multiplier;
                }
            }
        }

        return rule.getBaseScore(); // Return baseline risk score if zero-decay configured
    }

    private static double getMultiplier(double totalWindowSeconds, double windowCap, double maxMultiplier) {
        double elapsedFraction = totalWindowSeconds / windowCap;

        // Clamp fraction between 0.0 (happened instantly) and 1.0 (happened at the very end of the window)
        elapsedFraction = Math.clamp(elapsedFraction, 0.0, 1.0);

        // Linear interpolation: scale drops down from maxMultiplier to 1.0 as time elapses
        double scale = 1.0 - elapsedFraction;
        return 1.0 + ((maxMultiplier - 1.0) * scale);
    }

    private boolean isDuplicateAnchorFound(List<TimelineEvent> timeline, int currentIdx, String eventType) {
        for (int i = 0; i < currentIdx; i++) {
            if (timeline.get(i).getEventType().equals(eventType)) {
                return true;
            }
        }
        return false;
    }

    private int getRawTimelineIndexGap(List<TimelineEvent> rawTimeline, TimelineEvent current, TimelineEvent previous) {
        if (previous == null) return 1;
        int prevIdx = rawTimeline.indexOf(previous);
        int currIdx = rawTimeline.indexOf(current);

        // Handle fallback logic gracefully if tracking anchor event objects not fully indexed inside history list
        if (prevIdx == -1 || currIdx == -1) return 1;

        return Math.abs(currIdx - prevIdx);
    }
}
