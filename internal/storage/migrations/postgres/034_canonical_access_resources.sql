-- Rename legacy aggregate resource identifiers without changing actions,
-- bindings, scopes or assignments. The transformation is intentionally a
-- one-to-one replacement so deployment cannot gain permissions during upgrade.
UPDATE app_roles AS role
SET permissions_json = (
        SELECT COALESCE(jsonb_agg(
            CASE permission.value->>'resource'
                WHEN 'KAFKA_CONNECT' THEN jsonb_set(permission.value, '{resource}', '"CONNECTOR"'::jsonb)
                WHEN 'GROUP' THEN jsonb_set(permission.value, '{resource}', '"USER_ADMIN"'::jsonb)
                ELSE permission.value
            END
            ORDER BY permission.ordinality
        ), '[]'::jsonb)
        FROM jsonb_array_elements(role.permissions_json) WITH ORDINALITY AS permission(value, ordinality)
    ),
    updated_at = now()
WHERE role.permissions_json @> '[{"resource":"KAFKA_CONNECT"}]'::jsonb
   OR role.permissions_json @> '[{"resource":"GROUP"}]'::jsonb;
