CREATE TABLE IF NOT EXISTS platform_endpoint_credentials (
    ref TEXT PRIMARY KEY,
    auth_type TEXT NOT NULL CHECK (auth_type IN ('basic', 'bearer')),
    username TEXT NOT NULL DEFAULT '',
    password TEXT NOT NULL DEFAULT '',
    bearer_token TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CHECK (
        (auth_type = 'basic' AND btrim(username) <> '' AND password <> '' AND bearer_token = '') OR
        (auth_type = 'bearer' AND username = '' AND password = '' AND bearer_token <> '')
    )
);

