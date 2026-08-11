-- Run after migration 030 and save the CSV output. Permission and scope stay
-- on the same binding, which prevents a scope cross-product.
SELECT
    assignment.principal_source,
    assignment.principal_id,
    group_row.id AS role_set_id,
    permission.value->>'resource' AS resource,
    permission.value->>'action' AS action,
    COALESCE(binding.value->'cluster_patterns', '[]'::jsonb) AS cluster_scopes,
    COALESCE(binding.value->'resource_patterns', '[]'::jsonb) AS resource_scopes
FROM app_user_group_assignments assignment
JOIN app_groups group_row ON group_row.id = assignment.group_id
CROSS JOIN LATERAL jsonb_array_elements(group_row.role_bindings_json) binding(value)
JOIN app_roles role_row ON role_row.id = binding.value->>'role_id'
CROSS JOIN LATERAL jsonb_array_elements(role_row.permissions_json) permission(value)
ORDER BY principal_source, principal_id, role_set_id, resource, action,
         cluster_scopes::text, resource_scopes::text;
