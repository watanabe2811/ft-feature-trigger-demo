CREATE TABLE IF NOT EXISTS jdm_rules (
    id SERIAL PRIMARY KEY,
    rule_set VARCHAR(50) NOT NULL,
    version INTEGER NOT NULL,
    jdm_json JSONB NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jdm_rules_active
    ON jdm_rules (rule_set)
    WHERE active = TRUE;
