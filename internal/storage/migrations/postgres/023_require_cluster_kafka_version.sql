ALTER TABLE clusters
ADD CONSTRAINT clusters_kafka_version_required
CHECK (
    btrim(kafka_version) <> ''
    AND lower(btrim(kafka_version)) NOT IN ('auto', 'default')
) NOT VALID;
