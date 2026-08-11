ALTER TABLE identity_principals
    ADD COLUMN IF NOT EXISTS suspended_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS identity_principals_suspended_at_idx
    ON identity_principals (suspended_at)
    WHERE suspended_at IS NOT NULL;
