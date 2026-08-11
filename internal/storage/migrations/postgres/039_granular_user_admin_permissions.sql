-- Replace the final broad management permission with exact directory and
-- role-model lifecycle rights.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"USER_ADMIN","action":"MANAGE"}'::jsonb THEN
                    '[
                        {"resource":"USER_ADMIN","action":"READ"},
                        {"resource":"USER_ADMIN","action":"CREATE"},
                        {"resource":"USER_ADMIN","action":"UPDATE"},
                        {"resource":"USER_ADMIN","action":"DELETE"}
                    ]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"USER_ADMIN","action":"MANAGE"}]'::jsonb;
