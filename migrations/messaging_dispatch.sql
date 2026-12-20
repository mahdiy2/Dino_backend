-- Install before starting gateway or worker binaries. Leave in place on rollback.
CREATE TABLE IF NOT EXISTS message_dispatch (
    id serial PRIMARY KEY,
    message_id varchar(64) NOT NULL UNIQUE,
    kind varchar(12) NOT NULL,
    membership_version integer,
    created_at timestamp without time zone NOT NULL,
    available_at timestamp without time zone NOT NULL,
    lease varchar(36),
    attempts integer NOT NULL DEFAULT 0,
    error_class varchar(120),
    completed_at timestamp without time zone
);
CREATE INDEX IF NOT EXISTS ix_dispatch_ready ON message_dispatch (available_at, id)
    WHERE completed_at IS NULL;

CREATE TABLE IF NOT EXISTS message_push (
    id serial PRIMARY KEY,
    message_id varchar(64) NOT NULL,
    recipient_id integer NOT NULL,
    provider varchar(8) NOT NULL,
    expires_at timestamp without time zone NOT NULL,
    available_at timestamp without time zone NOT NULL,
    lease varchar(36),
    attempts integer NOT NULL DEFAULT 0,
    error_class varchar(120),
    completed_at timestamp without time zone,
    CONSTRAINT uq_message_push_target UNIQUE (message_id, recipient_id, provider)
);
CREATE INDEX IF NOT EXISTS ix_message_push_ready ON message_push (available_at, id)
    WHERE completed_at IS NULL;
CREATE INDEX IF NOT EXISTS ix_message_push_retention ON message_push (completed_at, id)
    WHERE completed_at IS NOT NULL AND lease IS NULL;
