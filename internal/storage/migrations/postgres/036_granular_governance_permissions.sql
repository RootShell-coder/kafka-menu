-- Split broad governance MANAGE permissions into the exact mutation classes
-- they previously granted. The expansion is one-way and idempotent.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"ACL","action":"MANAGE"}'::jsonb THEN
                    '[{"resource":"ACL","action":"CREATE"},{"resource":"ACL","action":"DELETE"}]'::jsonb
                WHEN permission.value @> '{"resource":"SCRAM","action":"MANAGE"}'::jsonb THEN
                    '[{"resource":"SCRAM","action":"UPDATE"},{"resource":"SCRAM","action":"DELETE"}]'::jsonb
                WHEN permission.value @> '{"resource":"QUOTA","action":"MANAGE"}'::jsonb THEN
                    '[{"resource":"QUOTA","action":"UPDATE"},{"resource":"QUOTA","action":"DELETE"}]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"ACL","action":"MANAGE"}]'::jsonb
   OR role.permissions_json @> '[{"resource":"SCRAM","action":"MANAGE"}]'::jsonb
   OR role.permissions_json @> '[{"resource":"QUOTA","action":"MANAGE"}]'::jsonb;
