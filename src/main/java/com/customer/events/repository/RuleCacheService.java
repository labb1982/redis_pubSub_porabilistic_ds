package com.customer.events.repository;

import com.customer.events.model.RuleConfig;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class RuleCacheService {

    // Primary System of Record Cache: RuleID -> Rule Object Mapping
    private final Map<String, RuleConfig> masterRuleCache = new ConcurrentHashMap<>();

    // Performance Index Matrix: EventType -> List of Rules affected by that event
    private final Map<String, List<RuleConfig>> eventToRulesIndex = new ConcurrentHashMap<>();

    public RuleCacheService() {}

    /**
     * Instantly resolves all active analyst rules that are impacted or triggered
     * by a given event type. This executes in O(1) time within the JVM heap.
     *
     * @param eventType The string identifier of the event (e.g., 'PASSWORD_RESET')
     * @return An unmodifiable, thread-safe list of active matching rules.
     */
    public List<RuleConfig> getRulesByAffectedEvent(String eventType) {
        if (eventType == null) return Collections.emptyList();

        List<RuleConfig> rules = eventToRulesIndex.get(eventType);
        return (rules != null) ? Collections.unmodifiableList(rules) : Collections.emptyList();
    }

    /**
     * Hot-swaps an active business analyst rule definition inside memory.
     * Executed directly by your native Kafka rule-update notification consumers.
     *
     * @param updatedRule The newly compiled RuleConfig payload sent from the web admin portal.
     */
    public void updateRuleInCache(RuleConfig updatedRule) {
        if (updatedRule == null || updatedRule.getRuleId() == null) return;

        String ruleId = updatedRule.getRuleId();

        // 1. If an older version of this rule exists, strip it out of the index matrices first
        if (masterRuleCache.containsKey(ruleId)) {
            removeRuleFromIndexes(ruleId);
        }

        // 2. If the rule is turned off or deleted by the analyst, stop here
        if (updatedRule.getSequencePattern() == null || updatedRule.getSequencePattern().isEmpty()) {
            masterRuleCache.remove(ruleId);
            return;
        }

        // 3. Commit the fresh rule into the primary cache map
        masterRuleCache.put(ruleId, updatedRule);

        // 4. Rebuild index mapping: link the rule to every event type it monitors
        List<String> affectedEvents = extractUniqueEventTypes(updatedRule);
        for (String eventType : affectedEvents) {
            eventToRulesIndex.computeIfAbsent(eventType, k -> new CopyOnWriteArrayList<>())
                    .add(updatedRule);
        }
    }

    /**
     * Completely purges a rule configuration from the streaming engine's runtime path.
     *
     * @param ruleId The target unique string rule tracking ID.
     */
    public void purgeRuleFromCache(String ruleId) {
        if (ruleId == null) return;
        removeRuleFromIndexes(ruleId);
        masterRuleCache.remove(ruleId);
    }

    private void removeRuleFromIndexes(String ruleId) {
        // Iterate across all inverse event arrays to prune references to the old rule schema
        for (Map.Entry<String, List<RuleConfig>> entry : eventToRulesIndex.entrySet()) {
            List<RuleConfig> rulesList = entry.getValue();
            rulesList.removeIf(rule -> rule.getRuleId().equals(ruleId));

            // Clean up the map node if no other active rules monitor this event type
            if (rulesList.isEmpty()) {
                eventToRulesIndex.remove(entry.getKey());
            }
        }
    }

    private List<String> extractUniqueEventTypes(RuleConfig rule) {
        List<String> eventTypes = new ArrayList<>();

        // Extract from the non-contiguous pattern step array
        if (rule.getSequencePattern() != null) {
            for (RuleConfig.PatternStep step : rule.getSequencePattern()) {
                if (step.getEventType() != null && !eventTypes.contains(step.getEventType())) {
                    eventTypes.add(step.getEventType());
                }
            }
        }

        // Extract from the breaker/exclusion array
        if (rule.getStrictExclusionEvents() != null) {
            for (String exclusionEvent : rule.getStrictExclusionEvents()) {
                if (exclusionEvent != null && !eventTypes.contains(exclusionEvent)) {
                    eventTypes.add(exclusionEvent);
                }
            }
        }

        return eventTypes;
    }
}
