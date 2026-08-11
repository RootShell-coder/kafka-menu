-- Convert every legacy direct capability grant into a dedicated role binding.
-- One role per grant preserves the original pairing between cluster and
-- resource scopes instead of broadening access through a cross-product.
CREATE OR REPLACE FUNCTION kafkamenu_legacy_glob_regex(value TEXT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    result TEXT := '^';
    position INTEGER := 1;
    character TEXT;
BEGIN
    WHILE position <= char_length(value) LOOP
        character := substr(value, position, 1);
        IF character = '*' THEN result := result || '.*';
        ELSIF character = '?' THEN result := result || '.';
        ELSIF character = '[' THEN
            -- path.Match and regular expressions share ordinary character
            -- classes. Translate the path.Match negation marker when present.
            IF substr(value, position + 1, 1) = '!' THEN
                result := result || '[^';
                position := position + 1;
            ELSE result := result || '[';
            END IF;
        ELSIF character IN ('.', '+', '(', ')', '{', '}', '|', '^', '$') THEN
            result := result || '\\' || character;
        ELSIF character = '\\' THEN result := result || '\\\\';
        ELSE result := result || character;
        END IF;
        position := position + 1;
    END LOOP;
    RETURN result || '$';
END;
$$;

CREATE OR REPLACE FUNCTION kafkamenu_legacy_exact_regex(value TEXT)
RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$
    SELECT '^' || regexp_replace(value, '([\\.\[\]{}()+*?|^$])', '\\\1', 'g') || '$'
$$;

CREATE TEMP TABLE legacy_access_permission_map (
    capability TEXT PRIMARY KEY,
    resource TEXT NOT NULL,
    action TEXT NOT NULL
) ON COMMIT DROP;

INSERT INTO legacy_access_permission_map VALUES
('cluster.view','CLUSTER','READ'),('cluster.manage','CLUSTER','MANAGE'),('cluster.update_features','CLUSTER','UPDATE_FEATURES'),
('broker.view','NODE','READ'),('broker.alter_config','NODE','ALTER_CONFIG'),('broker.elect_leader','NODE','ELECT_LEADER'),('broker.elect_unclean_leader','NODE','ELECT_UNCLEAN_LEADER'),
('topic.list','TOPIC','READ'),('topic.view','TOPIC','READ'),('topic.view_config','TOPIC','READ_CONFIG'),('topic.create','TOPIC','CREATE'),('topic.delete','TOPIC','DELETE'),('topic.alter_config','TOPIC','ALTER_CONFIG'),('topic.manage_partitions','TOPIC','MANAGE_PARTITIONS'),
('topic.delete_records','TOPIC_DATA','DELETE_RECORDS'),('message.read','TOPIC_DATA','READ'),('message.produce','TOPIC_DATA','PRODUCE'),
('consumer_group.view','CONSUMER_GROUP','READ'),('consumer_group.offset_reset','CONSUMER_GROUP','UPDATE_OFFSET'),('consumer_group.delete','CONSUMER_GROUP','DELETE'),('consumer_group.remove_member','CONSUMER_GROUP','REMOVE_MEMBER'),
('acl.view','ACL','READ'),('acl.manage','ACL','MANAGE'),('scram.view','SCRAM','READ'),('scram.manage','SCRAM','MANAGE'),
('quota.view','QUOTA','READ'),('quota.manage','QUOTA','MANAGE'),
('schema_registry.read','SCHEMA','READ'),('schema_registry.write','SCHEMA','UPDATE'),('schema_registry.delete','SCHEMA','DELETE'),
('ksqldb.read','KSQLDB','READ'),('ksqldb.execute','KSQLDB','EXECUTE'),('audit.view','AUDIT','READ'),
('settings.view','SETTINGS','READ'),('settings.manage','SETTINGS','MANAGE'),('secret.manage','SECRET','MANAGE'),('group.manage','GROUP','MANAGE');

-- Keep a durable, one-time rollback source. The rollback is intended for an
-- emergency deployment of the pre-030 binary, not as an application feature.
CREATE TABLE IF NOT EXISTS access_migration_030_backup_groups (
    group_id TEXT PRIMARY KEY,
    capability_grants_json JSONB NOT NULL,
    role_bindings_json JSONB NOT NULL,
    backed_up_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO access_migration_030_backup_groups (group_id, capability_grants_json, role_bindings_json)
SELECT id, capability_grants_json::jsonb, role_bindings_json
FROM app_groups
ON CONFLICT (group_id) DO NOTHING;

DO $$
DECLARE unknown_capability TEXT;
BEGIN
    SELECT grant_item.value->>'capability' INTO unknown_capability
    FROM app_groups group_row
    CROSS JOIN LATERAL jsonb_array_elements(group_row.capability_grants_json::jsonb) grant_item(value)
    LEFT JOIN legacy_access_permission_map permission ON permission.capability = grant_item.value->>'capability'
    WHERE permission.capability IS NULL
    LIMIT 1;
    IF unknown_capability IS NOT NULL THEN
        RAISE EXCEPTION 'cannot migrate unknown legacy capability %', unknown_capability;
    END IF;
END;
$$;

CREATE TEMP TABLE migrated_access_grants ON COMMIT DROP AS
SELECT
    group_row.id AS group_id,
    grant_item.ordinality,
    'migrated-' || substr(md5(group_row.id || ':' || grant_item.ordinality::text || ':' || grant_item.value::text), 1, 24) AS role_id,
    grant_item.value,
    permission.resource,
    permission.action
FROM app_groups group_row
CROSS JOIN LATERAL jsonb_array_elements(group_row.capability_grants_json::jsonb) WITH ORDINALITY grant_item(value, ordinality)
JOIN legacy_access_permission_map permission ON permission.capability = grant_item.value->>'capability';

INSERT INTO app_roles (id, name, description, kind, permissions_json, readonly, created_at, updated_at)
SELECT role_id,
       'Migrated ' || group_id || ' grant ' || ordinality,
       'Migrated from the legacy direct capability ' || (value->>'capability'),
       'custom',
       jsonb_build_array(jsonb_build_object('resource', resource, 'action', action)),
       false, now(), now()
FROM migrated_access_grants
ON CONFLICT (id) DO NOTHING;

WITH bindings AS (
    SELECT group_id, jsonb_agg(
        jsonb_build_object(
            'role_id', role_id,
            'cluster_patterns', COALESCE((
                SELECT jsonb_agg(kafkamenu_legacy_exact_regex(item))
                FROM jsonb_array_elements_text(value->'cluster_ids') item
            ), '[]'::jsonb),
            'resource_patterns', COALESCE((
                SELECT jsonb_agg(kafkamenu_legacy_glob_regex(item))
                FROM jsonb_array_elements_text(
                    CASE resource
                        WHEN 'TOPIC' THEN COALESCE(value->'topic_patterns', '[]'::jsonb)
                        WHEN 'TOPIC_DATA' THEN COALESCE(value->'topic_patterns', '[]'::jsonb)
                        WHEN 'CONSUMER_GROUP' THEN COALESCE(value->'consumer_group_patterns', '[]'::jsonb)
                        WHEN 'SCHEMA' THEN COALESCE(value->'schema_subject_patterns', '[]'::jsonb)
                        WHEN 'KSQLDB' THEN COALESCE(value->'ksqldb_object_patterns', '[]'::jsonb)
                        ELSE '[]'::jsonb
                    END
                ) item
            ), '[]'::jsonb)
        ) ORDER BY ordinality
    ) AS role_bindings
    FROM migrated_access_grants
    GROUP BY group_id
)
UPDATE app_groups group_row
SET role_bindings_json = bindings.role_bindings,
    updated_at = now()
FROM bindings
WHERE group_row.id = bindings.group_id;

ALTER TABLE app_groups DROP COLUMN capability_grants_json;
DROP FUNCTION kafkamenu_legacy_glob_regex(TEXT);
DROP FUNCTION kafkamenu_legacy_exact_regex(TEXT);
