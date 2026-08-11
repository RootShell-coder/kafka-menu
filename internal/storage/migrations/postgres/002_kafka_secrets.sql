CREATE TABLE IF NOT EXISTS kafka_secrets (
    ref TEXT PRIMARY KEY,
    username TEXT NOT NULL DEFAULT '',
    password TEXT NOT NULL DEFAULT '',
    auth_identity TEXT NOT NULL DEFAULT '',
    scram_authz_id TEXT NOT NULL DEFAULT '',
    access_token TEXT NOT NULL DEFAULT '',
    oauth_extensions_json TEXT NOT NULL DEFAULT '',
    kerberos_service TEXT NOT NULL DEFAULT '',
    kerberos_realm TEXT NOT NULL DEFAULT '',
    kerberos_config_path TEXT NOT NULL DEFAULT '',
    kerberos_auth_type TEXT NOT NULL DEFAULT '',
    kerberos_keytab_path TEXT NOT NULL DEFAULT '',
    kerberos_ccache_path TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
