UPDATE clusters
SET schema_registry_url = 'http://localhost:8081',
    updated_at = now()
WHERE btrim(schema_registry_url) = ''
  AND btrim(bootstrap_servers) IN ('localhost:9092', '127.0.0.1:9092');

UPDATE clusters
SET ksqldb_url = 'http://localhost:8088',
    updated_at = now()
WHERE btrim(ksqldb_url) = ''
  AND btrim(bootstrap_servers) IN ('localhost:9092', '127.0.0.1:9092');
