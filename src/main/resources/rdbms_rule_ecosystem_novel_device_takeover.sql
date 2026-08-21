-- DML from JSON rule_ecosystem_novel_device_takeover
-- Conditions are AND-ed. No sequence_pattern in the source JSON.
-- max_total_window_seconds is required by rules_master; 600s aligns with CMS velocity lookback.
-- priority omitted in JSON → default 100 (lower number still wins if mode is HIGHEST_PRIORITY).

INSERT INTO rules_master (
    rule_id, rule_name, target_perspective, base_score, priority,
    max_total_window_seconds, persist_in_redis, persist_in_cassandra, is_active
) VALUES (
    'rule_ecosystem_novel_device_takeover',
    'Ecosystem Novel Device Attempting High Velocity Operations',
    'DEVICE',
    85.00,
    100,
    600,
    TRUE,
    FALSE,
    TRUE
);

INSERT INTO rule_conditions (
    rule_id, condition_order, source, field, operator, value_json
) VALUES
    (
        'rule_ecosystem_novel_device_takeover',
        0,
        'CONTEXT_METRICS',
        'PAYER_IS_NEW_TO_ECOSYSTEM',
        'EQUALS',
        'true'::jsonb
    ),
    (
        'rule_ecosystem_novel_device_takeover',
        1,
        'CONTEXT_METRICS',
        'VELOCITY_ESTIMATE',
        'GREATER_THAN',
        '10'::jsonb
    );

-- {
--   "rule_id": "rule_ecosystem_novel_device_takeover",
--   "name": "Ecosystem Novel Device Attempting High Velocity Operations",
--   "target_perspective": "DEVICE",
--   "conditions": [
--     {
--       "source": "CONTEXT_METRICS",
--       "field": "PAYER_IS_NEW_TO_ECOSYSTEM",
--       "operator": "EQUALS",
--       "value": true
--     },
--     {
--       "source": "CONTEXT_METRICS",
--       "field": "VELOCITY_ESTIMATE",
--       "operator": "GREATER_THAN",
--       "value": 10
--     }
--   ],
--   "base_score": 85.0
-- }
