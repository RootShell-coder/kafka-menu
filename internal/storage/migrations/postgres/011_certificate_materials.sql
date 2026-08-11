CREATE TABLE IF NOT EXISTS certificate_materials (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('ca', 'client-cert', 'client-key')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
