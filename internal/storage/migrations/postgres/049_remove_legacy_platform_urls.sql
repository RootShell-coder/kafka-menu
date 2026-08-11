ALTER TABLE clusters DROP COLUMN IF EXISTS schema_registry_url;
ALTER TABLE clusters DROP COLUMN IF EXISTS ksqldb_url;
ALTER TABLE clusters DROP COLUMN IF EXISTS kafka_connect_url;

