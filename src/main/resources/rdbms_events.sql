-- Postgres event-rule configuration (v1: no maker/checker).
-- is_active is applied immediately. Kafka rule-updates-broadcast fans out heap hot-swap.

-- 1. Master Table: Core Rule Metadata
CREATE TABLE rules_master (
                              rule_id VARCHAR(64) PRIMARY KEY,
                              rule_name VARCHAR(128) NOT NULL,
                              target_perspective VARCHAR(32) NOT NULL, -- 'PAYER', 'BENEFICIARY', 'DEVICE', 'SIMILARITIES'
                              base_score DECIMAL(5,2) NOT NULL,        -- Baseline risk points
                              priority INT NOT NULL DEFAULT 100,      -- Lower number wins
                              max_total_window_seconds INT NOT NULL,   -- Overall sequence length cap
                              persist_in_redis BOOLEAN DEFAULT TRUE NOT NULL,
                              persist_in_cassandra BOOLEAN DEFAULT FALSE NOT NULL,
                              is_active BOOLEAN DEFAULT TRUE NOT NULL,
                              created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                              updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Child Table: Non-Contiguous Order Steps (1:N Relationship)
CREATE TABLE rule_pattern_steps (
                                    step_id BIGSERIAL PRIMARY KEY,
                                    rule_id VARCHAR(64) REFERENCES rules_master(rule_id) ON DELETE CASCADE,
                                    sequence_order INT NOT NULL,             -- Enforces step progression (0, 1, 2...)
                                    event_type VARCHAR(64) NOT NULL,         -- e.g., 'PASSWORD_RESET'
                                    quantifier VARCHAR(32) NOT NULL,      -- 'EXACTLY_ONE', 'ANYWHERE_FOLLOWING', 'IMMEDIATELY_FOLLOWING', 'NOT_OCCURRING_BETWEEN'
                                    UNIQUE (rule_id, sequence_order)         -- Guarantees single sorting sequence per rule
);

-- 3. Child Table: Breaker / Exclusion Criteria (1:N Relationship)
CREATE TABLE rule_exclusions (
                                 exclusion_id BIGSERIAL PRIMARY KEY,
                                 rule_id VARCHAR(64) REFERENCES rules_master(rule_id) ON DELETE CASCADE,
                                 exclusion_event_type VARCHAR(64) NOT NULL, -- Events that abort evaluation
                                 UNIQUE (rule_id, exclusion_event_type)
);

-- 4. Dependent Table: Volumetric Counter Configuration (1:1 Relationship)
CREATE TABLE rule_volumetric_cache (
                                       rule_id VARCHAR(64) PRIMARY KEY REFERENCES rules_master(rule_id) ON DELETE CASCADE,
                                       lookback_window_seconds INT NOT NULL,
                                       max_allowed_total_events INT NOT NULL,
                                       max_filler_to_signal_ratio DECIMAL(5,2) NOT NULL,
                                       score_amplification_multiplier DECIMAL(4,2) NOT NULL
);

-- 5. Dependent Table: Exponential Time-Decay Parameters (1:1 Relationship)
CREATE TABLE rule_recency_decay (
                                    rule_id VARCHAR(64) PRIMARY KEY REFERENCES rules_master(rule_id) ON DELETE CASCADE,
                                    decay_type VARCHAR(32) NOT NULL,          -- 'EXPONENTIAL', 'LINEAR'
                                    half_life_seconds INT NOT NULL,
                                    max_score_multiplier DECIMAL(4,2) NOT NULL
);

-- 6. Child Table: Metric / context predicates (1:N). All rows for a rule are AND-ed.
CREATE TABLE rule_conditions (
                                 condition_id BIGSERIAL PRIMARY KEY,
                                 rule_id VARCHAR(64) REFERENCES rules_master(rule_id) ON DELETE CASCADE,
                                 condition_order INT NOT NULL,
                                 source VARCHAR(64) NOT NULL,           -- e.g. 'CONTEXT_METRICS'
                                 field VARCHAR(128) NOT NULL,           -- e.g. 'VELOCITY_ESTIMATE'
                                 operator VARCHAR(32) NOT NULL,         -- 'EQUALS', 'GREATER_THAN', 'LESS_THAN', 'NOT_EQUALS'
                                 value_json JSONB NOT NULL,             -- JSON literal: true, 10, "x"
                                 UNIQUE (rule_id, condition_order),
                                 CONSTRAINT chk_rule_condition_operator
                                     CHECK (operator IN ('EQUALS', 'NOT_EQUALS', 'GREATER_THAN', 'LESS_THAN', 'GREATER_OR_EQUAL', 'LESS_OR_EQUAL'))
);

-- 7. Applicable-level winner policy (not per-rule; no maker/checker)
CREATE TABLE winner_aggregation_config (
                                           tenant_id VARCHAR(64) NOT NULL,
                                           channel_code VARCHAR(32) NOT NULL,
                                           winner_mode VARCHAR(32) NOT NULL, -- 'HIGHEST_PRIORITY' | 'HIGHEST_SCORE'
                                           updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                                           PRIMARY KEY (tenant_id, channel_code),
                                           CONSTRAINT chk_winner_mode CHECK (winner_mode IN ('HIGHEST_PRIORITY', 'HIGHEST_SCORE'))
);

-- Indexes for performance filtering on your Admin API reads
CREATE INDEX idx_rules_perspective ON rules_master(target_perspective, is_active);
CREATE INDEX idx_pattern_steps_lookup ON rule_pattern_steps(rule_id, sequence_order);
CREATE INDEX idx_rule_conditions_lookup ON rule_conditions(rule_id, condition_order);
