INSERT INTO app_roles (id, name, description, kind, permissions_json, readonly, created_at, updated_at)
VALUES
('admin', 'admin', 'All Kafka Menu application permissions', 'builtin', '[
 {"resource":"CLUSTER","action":"READ"},{"resource":"CLUSTER","action":"MANAGE"},{"resource":"CLUSTER","action":"UPDATE_FEATURES"},
 {"resource":"NODE","action":"READ"},{"resource":"NODE","action":"ALTER_CONFIG"},{"resource":"NODE","action":"ELECT_LEADER"},{"resource":"NODE","action":"ELECT_UNCLEAN_LEADER"},
 {"resource":"TOPIC","action":"READ"},{"resource":"TOPIC","action":"READ_CONFIG"},{"resource":"TOPIC","action":"CREATE"},{"resource":"TOPIC","action":"DELETE"},{"resource":"TOPIC","action":"ALTER_CONFIG"},{"resource":"TOPIC","action":"MANAGE_PARTITIONS"},
 {"resource":"TOPIC_DATA","action":"READ"},{"resource":"TOPIC_DATA","action":"PRODUCE"},{"resource":"TOPIC_DATA","action":"DELETE_RECORDS"},
 {"resource":"CONSUMER_GROUP","action":"READ"},{"resource":"CONSUMER_GROUP","action":"UPDATE_OFFSET"},{"resource":"CONSUMER_GROUP","action":"DELETE"},{"resource":"CONSUMER_GROUP","action":"REMOVE_MEMBER"},
 {"resource":"ACL","action":"READ"},{"resource":"ACL","action":"MANAGE"},{"resource":"SCRAM","action":"READ"},{"resource":"SCRAM","action":"MANAGE"},{"resource":"QUOTA","action":"READ"},{"resource":"QUOTA","action":"MANAGE"},
 {"resource":"SCHEMA","action":"READ"},{"resource":"SCHEMA","action":"UPDATE"},{"resource":"SCHEMA","action":"DELETE"},{"resource":"KSQLDB","action":"READ"},{"resource":"KSQLDB","action":"EXECUTE"},
 {"resource":"AUDIT","action":"READ"},{"resource":"SETTINGS","action":"READ"},{"resource":"SETTINGS","action":"MANAGE"},{"resource":"SECRET","action":"MANAGE"},{"resource":"GROUP","action":"MANAGE"}
]'::jsonb, true, now(), now()),
('reader', 'reader', 'Bounded read access to Kafka and platform resources', 'builtin', '[
 {"resource":"CLUSTER","action":"READ"},{"resource":"NODE","action":"READ"},{"resource":"TOPIC","action":"READ"},{"resource":"TOPIC","action":"READ_CONFIG"},
 {"resource":"TOPIC_DATA","action":"READ"},{"resource":"CONSUMER_GROUP","action":"READ"},{"resource":"ACL","action":"READ"},{"resource":"SCRAM","action":"READ"},
 {"resource":"QUOTA","action":"READ"},{"resource":"SCHEMA","action":"READ"},{"resource":"KSQLDB","action":"READ"},{"resource":"SETTINGS","action":"READ"}
]'::jsonb, true, now(), now()),
('no-roles', 'no-roles', 'Authenticated identity without application permissions', 'builtin', '[]'::jsonb, true, now(), now())
ON CONFLICT (id) DO UPDATE SET
 name=excluded.name, description=excluded.description, kind=excluded.kind,
 permissions_json=excluded.permissions_json, readonly=excluded.readonly, updated_at=excluded.updated_at;
