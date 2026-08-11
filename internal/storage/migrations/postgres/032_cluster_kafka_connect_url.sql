ALTER TABLE clusters ADD COLUMN IF NOT EXISTS kafka_connect_url text NOT NULL DEFAULT '';
