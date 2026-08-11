ALTER TABLE kafka_secrets
    DROP COLUMN access_token,
    ADD COLUMN oauth_token_url TEXT NOT NULL DEFAULT '',
    ADD COLUMN oauth_client_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN oauth_client_secret TEXT NOT NULL DEFAULT '',
    ADD COLUMN oauth_scopes_json TEXT NOT NULL DEFAULT '';
