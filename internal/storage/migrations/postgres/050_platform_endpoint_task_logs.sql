ALTER TABLE platform_endpoints
    ADD COLUMN IF NOT EXISTS task_log_url_template TEXT NOT NULL DEFAULT '';

ALTER TABLE platform_endpoints
    DROP CONSTRAINT IF EXISTS platform_endpoints_task_log_url_template_length;

ALTER TABLE platform_endpoints
    ADD CONSTRAINT platform_endpoints_task_log_url_template_length
    CHECK (length(task_log_url_template) <= 2048);
