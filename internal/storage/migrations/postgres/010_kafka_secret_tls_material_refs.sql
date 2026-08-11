-- This migration intentionally discards the obsolete TLS path/PEM fields.
-- Kafka Menu now stores only logical material references; PEM data is kept on
-- the server-managed certificate volume.
ALTER TABLE kafka_secrets ADD COLUMN IF NOT EXISTS tls_ca_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE kafka_secrets ADD COLUMN IF NOT EXISTS tls_client_cert_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE kafka_secrets ADD COLUMN IF NOT EXISTS tls_client_key_ref TEXT NOT NULL DEFAULT '';

ALTER TABLE kafka_secrets DROP COLUMN IF EXISTS tls_ca_pem;
ALTER TABLE kafka_secrets DROP COLUMN IF EXISTS tls_client_cert_pem;
ALTER TABLE kafka_secrets DROP COLUMN IF EXISTS tls_client_key_pem;
