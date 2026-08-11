-- Replace broad cluster management with exact configuration lifecycle rights.
-- Session selection and connection tests remain covered by CLUSTER:READ.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"CLUSTER","action":"MANAGE"}'::jsonb THEN
                    '[
                        {"resource":"CLUSTER","action":"CREATE"},
                        {"resource":"CLUSTER","action":"UPDATE"},
                        {"resource":"CLUSTER","action":"DELETE"},
                        {"resource":"CLUSTER","action":"READ_CONFIG"},
                        {"resource":"CLUSTER","action":"ALTER_CONFIG"}
                    ]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"CLUSTER","action":"MANAGE"}]'::jsonb;
