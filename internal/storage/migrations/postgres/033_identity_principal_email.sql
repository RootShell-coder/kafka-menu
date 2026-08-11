ALTER TABLE identity_principals
    ADD COLUMN IF NOT EXISTS email TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX IF NOT EXISTS identity_principals_oidc_email_unique
    ON identity_principals (LOWER(email))
    WHERE email <> '' AND principal_source LIKE 'oidc:%';
