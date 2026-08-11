-- Split broad Schema Registry mutation permissions into independently
-- assignable create, compatibility and deletion operations. Existing UPDATE
-- retains both operations it historically granted; existing DELETE retains
-- version and subject deletion.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(expanded.value ORDER BY permission.ordinality, expanded.ordinality), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE
                WHEN permission.value @> '{"resource":"SCHEMA","action":"UPDATE"}'::jsonb THEN
                    '[{"resource":"SCHEMA","action":"CREATE"},{"resource":"SCHEMA","action":"UPDATE_COMPATIBILITY"}]'::jsonb
                WHEN permission.value @> '{"resource":"SCHEMA","action":"DELETE"}'::jsonb THEN
                    '[{"resource":"SCHEMA","action":"DELETE_VERSION"},{"resource":"SCHEMA","action":"DELETE_SUBJECT"}]'::jsonb
                ELSE jsonb_build_array(permission.value)
            END
        ) WITH ORDINALITY AS expanded(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"SCHEMA","action":"UPDATE"}]'::jsonb
   OR role.permissions_json @> '[{"resource":"SCHEMA","action":"DELETE"}]'::jsonb;
