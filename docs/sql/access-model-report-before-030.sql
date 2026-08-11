-- Run against the pre-030 schema and save the CSV output. One row represents
-- one effective legacy grant; assignments are repeated deliberately.
SELECT
    assignment.principal_source,
    assignment.principal_id,
    group_row.id AS role_set_id,
    grant_item.value->>'capability' AS capability,
    COALESCE(grant_item.value->'cluster_ids', '[]'::jsonb) AS cluster_scopes,
    COALESCE(grant_item.value->'topic_patterns',
             grant_item.value->'consumer_group_patterns',
             grant_item.value->'schema_subject_patterns',
             grant_item.value->'ksqldb_object_patterns', '[]'::jsonb) AS resource_scopes
FROM app_user_group_assignments assignment
JOIN app_groups group_row ON group_row.id = assignment.group_id
CROSS JOIN LATERAL jsonb_array_elements(group_row.capability_grants_json::jsonb) grant_item(value)
ORDER BY principal_source, principal_id, role_set_id, capability,
         cluster_scopes::text, resource_scopes::text;
