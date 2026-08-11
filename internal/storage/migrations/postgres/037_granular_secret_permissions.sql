-- Expand the broad write-only material permission into metadata read and exact
-- lifecycle actions. SETTINGS:MANAGE is removed because no settings mutation
-- API exists; retaining it would advertise authority that cannot be exercised.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"SECRET","action":"MANAGE"}'::jsonb THEN
                    '[
                        {"resource":"SECRET","action":"READ"},
                        {"resource":"SECRET","action":"CREATE"},
                        {"resource":"SECRET","action":"UPDATE"},
                        {"resource":"SECRET","action":"DELETE"}
                    ]'::jsonb
                WHEN permission.value @> '{"resource":"SETTINGS","action":"MANAGE"}'::jsonb THEN '[]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"SECRET","action":"MANAGE"}]'::jsonb
   OR role.permissions_json @> '[{"resource":"SETTINGS","action":"MANAGE"}]'::jsonb;
