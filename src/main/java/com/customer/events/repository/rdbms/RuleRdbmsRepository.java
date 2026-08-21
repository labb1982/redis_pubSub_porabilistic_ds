package com.customer.events.repository.rdbms;

import com.customer.events.model.RuleConfig;
import com.customer.events.model.VolumeConfig;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

public class RuleRdbmsRepository {

    private final Connection connection;

    public RuleRdbmsRepository(Connection connection) {
        this.connection = connection;
    }

    public RuleConfig loadCompiledRule(String targetRuleId) throws SQLException {
        String sql = """
            SELECT m.rule_id, m.rule_name, m.target_perspective, m.base_score, m.max_total_window_seconds,
                   v.lookback_window_seconds, v.max_allowed_total_events, v.max_filler_to_signal_ratio, v.score_amplification_multiplier,
                   d.decay_type, d.half_life_seconds, d.max_score_multiplier
            FROM rules_master m
            LEFT JOIN rule_volumetric_cache v ON m.rule_id = v.rule_id
            LEFT JOIN rule_recency_decay d ON m.rule_id = d.rule_id
            WHERE m.rule_id = ? AND m.is_active = TRUE
            """;

        RuleConfig rule = null;

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, targetRuleId);
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    rule = new RuleConfig();
                    rule.setRuleId(rs.getString("rule_id"));
                    rule.setName(rs.getString("rule_name"));
                    rule.setTargetPerspective(rs.getString("target_perspective"));
                    rule.setBaseScore(rs.getDouble("base_score"));
                    rule.setMaxTotalWindowSeconds(rs.getLong("max_total_window_seconds"));

                    // Hydrate Volumetric Configuration Object (1:1)
                    Object lookbackWindowSeconds = rs.getObject("lookback_window_seconds");
                    if (lookbackWindowSeconds != null) {
                        var vol = new VolumeConfig();
                        vol.setLookbackWindowSeconds(toLong(lookbackWindowSeconds));
                        vol.setMaxAllowedTotalEvents(rs.getLong("max_allowed_total_events"));
                        vol.setMaxFillerToSignalRatio(rs.getDouble("max_filler_to_signal_ratio"));
                        vol.setScoreAmplificationMultiplier(rs.getDouble("score_amplification_multiplier"));
                        rule.setVolumeCounterCache(vol);
                    }

                    // Hydrate Decay Configuration Object (1:1)
                    if (rs.getString("decay_type") != null) {
                        var decay = new RuleConfig.DecayConfig();
                        decay.setType(rs.getString("decay_type"));
                        decay.setHalfLifeSeconds(rs.getLong("half_life_seconds"));
                        decay.setMaxScoreMultiplier(rs.getDouble("max_score_multiplier"));
                        rule.setRecencyDecay(decay);
                    }
                }
            }
        }

        if (rule != null) {
            // Lazy load the 1:N Collections (Steps and Exclusions)
            rule.setSequencePattern(loadPatternSteps(targetRuleId));
            rule.setStrictExclusionEvents(loadExclusions(targetRuleId));
        }

        return rule;
    }

    private long toLong(Object lookbackWindowSeconds) {
        if(lookbackWindowSeconds instanceof Long aLong){
            return aLong;
        }
        if(lookbackWindowSeconds instanceof Number number){
            return number.longValue();
        }
        if(lookbackWindowSeconds instanceof  String string){
            return Long.parseLong(string);
        }
        throw new RuntimeException("unknow type");
    }

    private List<RuleConfig.PatternStep> loadPatternSteps(String ruleId) throws SQLException {
        String sql = "SELECT event_type, quantifier FROM rule_pattern_steps WHERE rule_id = ? ORDER BY sequence_order ASC";
        List<RuleConfig.PatternStep> steps = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, ruleId);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    var step = new RuleConfig.PatternStep();
                    step.setEventType(rs.getString("event_type"));
                    step.setQuantifier(rs.getString("quantifier"));
                    steps.add(step);
                }
            }
        }
        return steps;
    }

    private List<String> loadExclusions(String ruleId) throws SQLException {
        String sql = "SELECT exclusion_event_type FROM rule_exclusions WHERE rule_id = ?";
        List<String> exclusions = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, ruleId);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    exclusions.add(rs.getString("exclusion_event_type"));
                }
            }
        }
        return exclusions;
    }
}
