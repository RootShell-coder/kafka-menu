-- Migration 027 originally referenced kafka_secrets.id although the table's
-- primary key is ref. Replace the trigger function for already-migrated bases.
CREATE OR REPLACE FUNCTION invalidate_material_capability_snapshots() RETURNS trigger AS $$
BEGIN
    DELETE FROM cluster_capability_snapshots s
    USING clusters c, kafka_secrets k
    WHERE s.cluster_id = c.id AND c.secret_ref = k.ref
      AND (k.tls_ca_ref = NEW.id OR k.tls_client_cert_ref = NEW.id OR k.tls_client_key_ref = NEW.id);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
