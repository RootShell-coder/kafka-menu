-- Split legacy connector READ into cluster/plugin and connector reads, and
-- replace MANAGE with the exact mutation operations it previously allowed.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"CONNECTOR","action":"READ"}'::jsonb
                     AND NOT role.permissions_json @> '[{"resource":"CONNECT_CLUSTER","action":"READ"}]'::jsonb THEN
                    '[
                        {"resource":"CONNECT_CLUSTER","action":"READ"},
                        {"resource":"CONNECTOR","action":"READ"}
                    ]'::jsonb
                WHEN permission.value @> '{"resource":"CONNECTOR","action":"MANAGE"}'::jsonb THEN
                    '[
                        {"resource":"CONNECTOR","action":"CREATE"},
                        {"resource":"CONNECTOR","action":"UPDATE"},
                        {"resource":"CONNECTOR","action":"DELETE"},
                        {"resource":"CONNECTOR","action":"CONTROL_STATE"}
                    ]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE (role.permissions_json @> '[{"resource":"CONNECTOR","action":"READ"}]'::jsonb
       AND NOT role.permissions_json @> '[{"resource":"CONNECT_CLUSTER","action":"READ"}]'::jsonb)
   OR role.permissions_json @> '[{"resource":"CONNECTOR","action":"MANAGE"}]'::jsonb;
