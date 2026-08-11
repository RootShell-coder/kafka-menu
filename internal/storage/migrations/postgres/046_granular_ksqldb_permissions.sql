-- Preserve the access previously granted by KSQLDB:READ while separating
-- metadata and bounded pull queries. Push and terminate did not previously
-- exist, so only the builtin administrator receives those new operations.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"KSQLDB","action":"READ"}'::jsonb THEN
                    '[{"resource":"KSQLDB","action":"READ"},{"resource":"KSQLDB","action":"PULL_QUERY"}]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"KSQLDB","action":"READ"}]'::jsonb;

UPDATE app_roles
SET permissions_json = permissions_json ||
        '[{"resource":"KSQLDB","action":"PUSH_QUERY"},{"resource":"KSQLDB","action":"TERMINATE"}]'::jsonb,
    updated_at = now()
WHERE id = 'admin'
  AND kind = 'builtin'
  AND NOT permissions_json @> '[{"resource":"KSQLDB","action":"PUSH_QUERY"}]'::jsonb;

