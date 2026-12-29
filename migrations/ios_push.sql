BEGIN;
ALTER TABLE apns_registrations ADD COLUMN IF NOT EXISTS user_id INTEGER REFERENCES users(id) ON DELETE CASCADE;
CREATE INDEX IF NOT EXISTS ix_apns_registrations_user_id ON apns_registrations(user_id);
ALTER TABLE apns_registrations ADD COLUMN IF NOT EXISTS environment VARCHAR(12);
ALTER TABLE android_campaign ADD COLUMN IF NOT EXISTS platform VARCHAR(12) NOT NULL DEFAULT 'android';
CREATE TABLE IF NOT EXISTS ios_delivery (
	id SERIAL NOT NULL,
	device VARCHAR(36) NOT NULL,
	uid INTEGER NOT NULL,
	ref VARCHAR(80) NOT NULL,
	campaign VARCHAR(36),
	expires TIMESTAMP WITHOUT TIME ZONE NOT NULL,
	due TIMESTAMP WITHOUT TIME ZONE,
	queued TIMESTAMP WITHOUT TIME ZONE,
	accepted TIMESTAMP WITHOUT TIME ZONE,
	received TIMESTAMP WITHOUT TIME ZONE,
	posted TIMESTAMP WITHOUT TIME ZONE,
	opened TIMESTAMP WITHOUT TIME ZONE,
	attempts INTEGER,
	status VARCHAR(32),
	PRIMARY KEY (id),
	UNIQUE (device, uid, ref)
);
CREATE INDEX IF NOT EXISTS ix_ios_delivery_due ON ios_delivery (due);
CREATE INDEX IF NOT EXISTS ix_ios_delivery_campaign ON ios_delivery (campaign);
COMMIT;
