-- DML: five Type 1 threat scenarios from customer_event.docx
-- Apply after rdbms_events.sql. No maker/checker: is_active takes effect immediately.
-- Cuckoo novelty / device:cifs / JanusGraph are evaluator features, not columns.

INSERT INTO winner_aggregation_config (tenant_id, channel_code, winner_mode)
VALUES ('DEFAULT', 'ALL', 'HIGHEST_PRIORITY')
ON CONFLICT (tenant_id, channel_code) DO UPDATE SET winner_mode = EXCLUDED.winner_mode;

-- ---------------------------------------------------------------------------
-- A. Account Takeover (ATO) and Wealth Drainage — PAYER
-- Window 30m. Recency: <5 min → near-max exponential multiplier (score up to 100).
-- ---------------------------------------------------------------------------
INSERT INTO rules_master (
    rule_id, rule_name, target_perspective, base_score, priority,
    max_total_window_seconds, persist_in_redis, persist_in_cassandra, is_active
) VALUES (
    'threat_ato_drainage_v1',
    'ATO and Wealth Drainage',
    'PAYER',
    70.00,
    10,
    1800,
    TRUE, FALSE, TRUE
);

INSERT INTO rule_pattern_steps (rule_id, sequence_order, event_type, quantifier) VALUES
    ('threat_ato_drainage_v1', 0, 'INCORRECT_PASSWORD_ATTEMPT', 'EXACTLY_ONE'),
    ('threat_ato_drainage_v1', 1, 'PASSWORD_RESET',             'ANYWHERE_FOLLOWING'),
    ('threat_ato_drainage_v1', 2, 'DEVICE_CHANGE',              'ANYWHERE_FOLLOWING'),
    ('threat_ato_drainage_v1', 3, 'BENEFICIARY_ADDITION',       'ANYWHERE_FOLLOWING'),
    ('threat_ato_drainage_v1', 4, 'TRANSACTION_LIMIT_CHANGE',   'ANYWHERE_FOLLOWING');

INSERT INTO rule_exclusions (rule_id, exclusion_event_type) VALUES
    ('threat_ato_drainage_v1', 'ACCOUNT_DEACTIVATION'),
    ('threat_ato_drainage_v1', 'CARD_BLOCK_UNBLOCK_HOTLIST');

INSERT INTO rule_volumetric_cache (
    rule_id, lookback_window_seconds, max_allowed_total_events,
    max_filler_to_signal_ratio, score_amplification_multiplier
) VALUES ('threat_ato_drainage_v1', 600, 20, 3.00, 1.75);

INSERT INTO rule_recency_decay (rule_id, decay_type, half_life_seconds, max_score_multiplier)
VALUES ('threat_ato_drainage_v1', 'EXPONENTIAL', 150, 1.43);

-- ---------------------------------------------------------------------------
-- B. Device-Farming and Automated Credential Stuffing — DEVICE
-- 2-minute volume (40 security errors). device:cifs SCARD > 3 is a Redis feature.
-- ---------------------------------------------------------------------------
INSERT INTO rules_master (
    rule_id, rule_name, target_perspective, base_score, priority,
    max_total_window_seconds, persist_in_redis, persist_in_cassandra, is_active
) VALUES (
    'threat_device_farm_stuffing_v1',
    'Device-Farming and Automated Credential Stuffing',
    'DEVICE',
    60.00,
    20,
    120,
    TRUE, FALSE, TRUE
);

INSERT INTO rule_pattern_steps (rule_id, sequence_order, event_type, quantifier) VALUES
    ('threat_device_farm_stuffing_v1', 0, 'INCORRECT_PASSWORD_ATTEMPT', 'EXACTLY_ONE'),
    ('threat_device_farm_stuffing_v1', 1, 'INCORRECT_PASSWORD_ATTEMPT', 'ANYWHERE_FOLLOWING'),
    ('threat_device_farm_stuffing_v1', 2, 'INCORRECT_PASSWORD_ATTEMPT', 'ANYWHERE_FOLLOWING'),
    ('threat_device_farm_stuffing_v1', 3, 'PASSWORD_RESET_ATTEMPT',     'ANYWHERE_FOLLOWING');

INSERT INTO rule_volumetric_cache (
    rule_id, lookback_window_seconds, max_allowed_total_events,
    max_filler_to_signal_ratio, score_amplification_multiplier
) VALUES ('threat_device_farm_stuffing_v1', 120, 40, 5.00, 1.75);

INSERT INTO rule_recency_decay (rule_id, decay_type, half_life_seconds, max_score_multiplier)
VALUES ('threat_device_farm_stuffing_v1', 'EXPONENTIAL', 60, 1.50);

-- ---------------------------------------------------------------------------
-- C. Synthetic Identity and Mule Account Ring Formation — BENEFICIARY
-- 12-month sleeper is Type 2 / RRD (DORMANT_ACCOUNT_ACCESS), not this window.
-- persist_in_cassandra for profile trail; graph 2-hop stays async off 20ms path.
-- ---------------------------------------------------------------------------
INSERT INTO rules_master (
    rule_id, rule_name, target_perspective, base_score, priority,
    max_total_window_seconds, persist_in_redis, persist_in_cassandra, is_active
) VALUES (
    'threat_synthetic_mule_ring_v1',
    'Synthetic Identity and Mule Account Ring Formation',
    'BENEFICIARY',
    65.00,
    30,
    1800,
    TRUE, TRUE, TRUE
);

INSERT INTO rule_pattern_steps (rule_id, sequence_order, event_type, quantifier) VALUES
    ('threat_synthetic_mule_ring_v1', 0, 'ACCOUNT_REACTIVATION',      'EXACTLY_ONE'),
    ('threat_synthetic_mule_ring_v1', 1, 'KYC_UPDATE',                'ANYWHERE_FOLLOWING'),
    ('threat_synthetic_mule_ring_v1', 2, 'BENEFICIARY_MODIFICATION',  'ANYWHERE_FOLLOWING'),
    ('threat_synthetic_mule_ring_v1', 3, 'TRANSACTION_LIMIT_CHANGE',  'ANYWHERE_FOLLOWING');

INSERT INTO rule_exclusions (rule_id, exclusion_event_type) VALUES
    ('threat_synthetic_mule_ring_v1', 'ACCOUNT_DEACTIVATION');

INSERT INTO rule_volumetric_cache (
    rule_id, lookback_window_seconds, max_allowed_total_events,
    max_filler_to_signal_ratio, score_amplification_multiplier
) VALUES ('threat_synthetic_mule_ring_v1', 1800, 25, 4.00, 1.50);

INSERT INTO rule_recency_decay (rule_id, decay_type, half_life_seconds, max_score_multiplier)
VALUES ('threat_synthetic_mule_ring_v1', 'LINEAR', 900, 1.40);

-- ---------------------------------------------------------------------------
-- D. SIM-Swap Identity Cloning — PAYER
-- Telco SIM_SWAP_DETECTION retained across ~10 min pauses (window 15 min).
-- ---------------------------------------------------------------------------
INSERT INTO rules_master (
    rule_id, rule_name, target_perspective, base_score, priority,
    max_total_window_seconds, persist_in_redis, persist_in_cassandra, is_active
) VALUES (
    'threat_sim_swap_clone_v1',
    'SIM-Swap Identity Cloning',
    'PAYER',
    80.00,
    15,
    900,
    TRUE, FALSE, TRUE
);

INSERT INTO rule_pattern_steps (rule_id, sequence_order, event_type, quantifier) VALUES
    ('threat_sim_swap_clone_v1', 0, 'SIM_SWAP_DETECTION',        'EXACTLY_ONE'),
    ('threat_sim_swap_clone_v1', 1, 'PASSWORD_RESET',            'ANYWHERE_FOLLOWING'),
    ('threat_sim_swap_clone_v1', 2, 'TWO_FA_OPTION_DOWNGRADE',   'ANYWHERE_FOLLOWING'),
    ('threat_sim_swap_clone_v1', 3, 'BENEFICIARY_ADDITION',      'ANYWHERE_FOLLOWING');

INSERT INTO rule_recency_decay (rule_id, decay_type, half_life_seconds, max_score_multiplier)
VALUES ('threat_sim_swap_clone_v1', 'EXPONENTIAL', 300, 1.25);

-- ---------------------------------------------------------------------------
-- E. Social Engineering / Push Payment Fraud — BENEFICIARY
-- CF.EXISTS novelty is a Redis feature, not a SQL column.
-- ---------------------------------------------------------------------------
INSERT INTO rules_master (
    rule_id, rule_name, target_perspective, base_score, priority,
    max_total_window_seconds, persist_in_redis, persist_in_cassandra, is_active
) VALUES (
    'threat_app_push_payment_v1',
    'Social Engineering and Push Payment Fraud',
    'BENEFICIARY',
    55.00,
    40,
    1800,
    TRUE, FALSE, TRUE
);

INSERT INTO rule_pattern_steps (rule_id, sequence_order, event_type, quantifier) VALUES
    ('threat_app_push_payment_v1', 0, 'SUCCESSFUL_LOGIN',           'EXACTLY_ONE'),
    ('threat_app_push_payment_v1', 1, 'BENEFICIARY_ADDITION',       'ANYWHERE_FOLLOWING'),
    ('threat_app_push_payment_v1', 2, 'CHANNEL_ACTIVATION',         'ANYWHERE_FOLLOWING'),
    ('threat_app_push_payment_v1', 3, 'TRANSACTION_LIMIT_CHANGE',   'ANYWHERE_FOLLOWING');

INSERT INTO rule_volumetric_cache (
    rule_id, lookback_window_seconds, max_allowed_total_events,
    max_filler_to_signal_ratio, score_amplification_multiplier
) VALUES ('threat_app_push_payment_v1', 600, 15, 3.00, 1.50);

INSERT INTO rule_recency_decay (rule_id, decay_type, half_life_seconds, max_score_multiplier)
VALUES ('threat_app_push_payment_v1', 'EXPONENTIAL', 300, 1.60);
