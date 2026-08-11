UPDATE identity_principals
SET email = LOWER(BTRIM(email))
WHERE principal_source LIKE 'oidc:%';

DO $$
DECLARE missing_identity TEXT;
DECLARE duplicate_email TEXT;
BEGIN
    SELECT principal_source || '/' || principal_id INTO missing_identity
    FROM identity_principals
    WHERE principal_source LIKE 'oidc:%' AND email = ''
    LIMIT 1;
    IF missing_identity IS NOT NULL THEN
        RAISE EXCEPTION 'OIDC identity % has no verified email; remove or repair it before migration 042', missing_identity;
    END IF;

    SELECT LOWER(email) INTO duplicate_email
    FROM identity_principals
    WHERE principal_source LIKE 'oidc:%'
    GROUP BY LOWER(email)
    HAVING COUNT(*) > 1
    LIMIT 1;
    IF duplicate_email IS NOT NULL THEN
        RAISE EXCEPTION 'OIDC verified email % belongs to multiple active identities; resolve the collision before migration 042', duplicate_email;
    END IF;
END;
$$;

ALTER TABLE identity_principals
    ADD CONSTRAINT identity_principals_oidc_email_required
    CHECK (principal_source NOT LIKE 'oidc:%' OR email <> '');
