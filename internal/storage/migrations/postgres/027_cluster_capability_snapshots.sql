CREATE TABLE IF NOT EXISTS cluster_capability_snapshots (
    cluster_id TEXT PRIMARY KEY REFERENCES clusters(id) ON DELETE CASCADE,
    configured_kafka_version TEXT NOT NULL,
    compatible BOOLEAN NOT NULL,
    compatibility_error TEXT NOT NULL DEFAULT '',
    mixed BOOLEAN NOT NULL,
    observed_broker_count INTEGER NOT NULL,
    successful_broker_count INTEGER NOT NULL,
    profiles_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    common_apis_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    probed_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    source TEXT NOT NULL DEFAULT 'live'
);

CREATE OR REPLACE FUNCTION invalidate_cluster_capability_snapshot() RETURNS trigger AS $$
BEGIN
    IF (OLD.bootstrap_servers, OLD.tls_enabled, OLD.tls_server_name, OLD.tls_min_version,
        OLD.sasl_mechanism, OLD.kafka_version, OLD.secret_ref)
       IS DISTINCT FROM
       (NEW.bootstrap_servers, NEW.tls_enabled, NEW.tls_server_name, NEW.tls_min_version,
        NEW.sasl_mechanism, NEW.kafka_version, NEW.secret_ref) THEN
        DELETE FROM cluster_capability_snapshots WHERE cluster_id = NEW.id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS clusters_invalidate_capability_snapshot ON clusters;
CREATE TRIGGER clusters_invalidate_capability_snapshot
AFTER UPDATE ON clusters FOR EACH ROW EXECUTE FUNCTION invalidate_cluster_capability_snapshot();

CREATE OR REPLACE FUNCTION invalidate_material_capability_snapshots() RETURNS trigger AS $$
BEGIN
    DELETE FROM cluster_capability_snapshots s
    USING clusters c, kafka_secrets k
    WHERE s.cluster_id = c.id AND c.secret_ref = k.ref
      AND (k.tls_ca_ref = NEW.id OR k.tls_client_cert_ref = NEW.id OR k.tls_client_key_ref = NEW.id);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS materials_invalidate_capability_snapshot ON certificate_materials;
CREATE TRIGGER materials_invalidate_capability_snapshot
AFTER UPDATE ON certificate_materials FOR EACH ROW EXECUTE FUNCTION invalidate_material_capability_snapshots();
