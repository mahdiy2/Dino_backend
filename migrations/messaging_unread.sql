-- Optional private unread projection. Install and verify before enabling readers.
CREATE TABLE IF NOT EXISTS messaging_unread_items (
    message_id varchar(64) PRIMARY KEY,
    account_id integer NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    sender varchar(80) NOT NULL,
    sent_at timestamp NOT NULL,
    row_id integer NOT NULL,
    message_type varchar(24) NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_messaging_unread_head ON messaging_unread_items
    (account_id, sender, sent_at DESC, row_id DESC);
CREATE TABLE IF NOT EXISTS messaging_unread_counts (
    account_id integer NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    sender varchar(80) NOT NULL,
    total bigint NOT NULL CHECK (total >= 0),
    PRIMARY KEY (account_id, sender)
);
CREATE INDEX IF NOT EXISTS ix_messaging_nonempty_counts ON messaging_unread_counts
    (account_id, sender) WHERE total > 0;

-- Nullable during upgrade from the original projection. Readers only match
-- verified IDs. Both sides cascade so recycled names cannot inherit counts.
ALTER TABLE messaging_unread_items ADD COLUMN IF NOT EXISTS sender_id integer REFERENCES users(id) ON DELETE CASCADE;
ALTER TABLE messaging_unread_counts ADD COLUMN IF NOT EXISTS sender_id integer REFERENCES users(id) ON DELETE CASCADE;
CREATE INDEX IF NOT EXISTS ix_unread_item_sender ON messaging_unread_items(sender_id);
CREATE INDEX IF NOT EXISTS ix_unread_count_sender ON messaging_unread_counts(sender_id);

-- Serialize local hides and canonical updates with backfill. The item PK is
-- the idempotency boundary, so overlapping installers cannot double count.
CREATE OR REPLACE FUNCTION messaging_refresh_unread(mid text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    item messaging_unread_items%ROWTYPE;
    prior messaging_unread_items%ROWTYPE;
BEGIN
    PERFORM 1 FROM private_messages WHERE message_id=mid FOR UPDATE;
    SELECT p.message_id, u.id, p.sender_username, p.timestamp, p.id, p.message_type, peer.id INTO item
    FROM private_messages p JOIN users u ON u.username=p.recipient_username AND u.created_at<=p.timestamp
    JOIN users peer ON peer.username=p.sender_username AND peer.created_at<=p.timestamp
    WHERE p.message_id=mid AND p.seen_at IS NULL AND p.deleted_for_everyone IS FALSE
        AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                        WHERE d.message_id=mid AND d.username=p.recipient_username);
    DELETE FROM messaging_unread_items i WHERE i.message_id=mid
        AND (i.account_id, i.sender, i.sender_id) IS DISTINCT FROM (item.account_id, item.sender, item.sender_id)
        RETURNING * INTO prior;
    IF FOUND THEN
        UPDATE messaging_unread_counts SET total=total-1
            WHERE account_id=prior.account_id AND sender=prior.sender;
    END IF;
    IF item.account_id IS NULL THEN RETURN; END IF;
    INSERT INTO messaging_unread_items SELECT item.* ON CONFLICT DO NOTHING;
    IF FOUND THEN
        INSERT INTO messaging_unread_counts VALUES(item.account_id, item.sender, 1, item.sender_id)
        ON CONFLICT(account_id,sender) DO UPDATE SET total=messaging_unread_counts.total+1,
            sender_id=excluded.sender_id;
    ELSE
        UPDATE messaging_unread_items SET sent_at=item.sent_at, row_id=item.row_id, message_type=item.message_type
            WHERE message_id=mid AND (sent_at,row_id,message_type)
                IS DISTINCT FROM (item.sent_at,item.row_id,item.message_type);
    END IF;
END $$;

CREATE OR REPLACE FUNCTION messaging_capture_unread() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' OR (TG_OP='UPDATE' AND OLD.message_id<>NEW.message_id) THEN
        PERFORM messaging_refresh_unread(OLD.message_id);
    END IF;
    IF TG_OP<>'DELETE' THEN PERFORM messaging_refresh_unread(NEW.message_id); END IF;
    RETURN NULL;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='private_messages'::regclass
                   AND tgname='capture_unread_v2') THEN
        CREATE TRIGGER capture_unread_v2 AFTER INSERT OR DELETE OR UPDATE OF
            seen_at, deleted_for_everyone, sender_username, recipient_username,
            message_id, message_type, timestamp ON private_messages
            FOR EACH ROW EXECUTE FUNCTION messaging_capture_unread();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='private_message_user_deletes'::regclass
                   AND tgname='capture_unread_v2') THEN
        CREATE TRIGGER capture_unread_v2 AFTER INSERT OR UPDATE OR DELETE ON private_message_user_deletes
            FOR EACH ROW EXECUTE FUNCTION messaging_capture_unread();
    END IF;
END $$;

-- One latest visible private message per directed pair. Rows with no current
-- head are retained as serialization points, never shown to readers.
CREATE TABLE IF NOT EXISTS messaging_contact_heads (
    account_id integer NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    peer_id integer NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    sent_at timestamp,
    row_id integer,
    PRIMARY KEY (account_id, peer_id)
);
CREATE INDEX IF NOT EXISTS ix_messaging_contact_peer ON messaging_contact_heads(peer_id);
CREATE INDEX IF NOT EXISTS ix_messaging_contact_page ON messaging_contact_heads
    (account_id, sent_at DESC, row_id DESC, peer_id) WHERE sent_at IS NOT NULL;

CREATE OR REPLACE FUNCTION messaging_refresh_pair(first_name text, second_name text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    pair record;
    latest record;
BEGIN
    FOR pair IN
        SELECT u.id AS viewer, v.id AS peer, u.username AS viewer_name,
               greatest(u.created_at,v.created_at) AS earliest
        FROM users u JOIN users v ON u.id<>v.id
        WHERE u.username IN (first_name,second_name) AND v.username IN (first_name,second_name)
        ORDER BY u.id
    LOOP
        INSERT INTO messaging_contact_heads(account_id,peer_id) VALUES(pair.viewer,pair.peer)
        ON CONFLICT DO NOTHING;
        PERFORM 1 FROM messaging_contact_heads WHERE account_id=pair.viewer AND peer_id=pair.peer FOR UPDATE;
        SELECT * INTO latest FROM (
            (SELECT p.timestamp,p.id FROM private_messages p
             WHERE p.sender_username=first_name AND p.recipient_username=second_name
               AND p.deleted_for_everyone IS FALSE AND p.timestamp>=pair.earliest
               AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                   WHERE d.username=pair.viewer_name AND d.message_id=p.message_id)
             ORDER BY p.timestamp DESC,p.id DESC LIMIT 1)
            UNION ALL
            (SELECT p.timestamp,p.id FROM private_messages p
             WHERE p.sender_username=second_name AND p.recipient_username=first_name
               AND p.deleted_for_everyone IS FALSE AND p.timestamp>=pair.earliest
               AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                   WHERE d.username=pair.viewer_name AND d.message_id=p.message_id)
             ORDER BY p.timestamp DESC,p.id DESC LIMIT 1)
        ) heads ORDER BY timestamp DESC,id DESC LIMIT 1;
        UPDATE messaging_contact_heads SET sent_at=latest.timestamp,row_id=latest.id
        WHERE account_id=pair.viewer AND peer_id=pair.peer
          AND (sent_at,row_id) IS DISTINCT FROM (latest.timestamp,latest.id);
    END LOOP;
END $$;

CREATE OR REPLACE FUNCTION messaging_capture_pair() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    pair record;
BEGIN
    IF TG_TABLE_NAME='private_messages' THEN
        IF TG_OP='DELETE' OR (TG_OP='UPDATE' AND (OLD.sender_username,OLD.recipient_username)
            IS DISTINCT FROM (NEW.sender_username,NEW.recipient_username)) THEN
            PERFORM messaging_refresh_pair(OLD.sender_username,OLD.recipient_username);
        END IF;
        IF TG_OP<>'DELETE' THEN
            PERFORM messaging_refresh_pair(NEW.sender_username,NEW.recipient_username);
        END IF;
    ELSE
        -- Same order as canonical changes, before either directed head lock.
        PERFORM 1 FROM private_messages
            WHERE message_id IN (CASE WHEN TG_OP<>'INSERT' THEN OLD.message_id END,
                                 CASE WHEN TG_OP<>'DELETE' THEN NEW.message_id END)
            ORDER BY id FOR UPDATE;
        FOR pair IN SELECT DISTINCT sender_username,recipient_username FROM private_messages
            WHERE message_id IN (CASE WHEN TG_OP<>'INSERT' THEN OLD.message_id END,
                                 CASE WHEN TG_OP<>'DELETE' THEN NEW.message_id END)
            ORDER BY 1,2
        LOOP
            PERFORM messaging_refresh_pair(pair.sender_username,pair.recipient_username);
        END LOOP;
    END IF;
    RETURN NULL;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='private_messages'::regclass
                   AND tgname='capture_contact_v2') THEN
        CREATE TRIGGER capture_contact_v2 AFTER INSERT OR DELETE OR UPDATE OF
            deleted_for_everyone,sender_username,recipient_username,message_id,timestamp ON private_messages
            FOR EACH ROW EXECUTE FUNCTION messaging_capture_pair();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='private_message_user_deletes'::regclass
                   AND tgname='capture_contact_v2') THEN
        CREATE TRIGGER capture_contact_v2 AFTER INSERT OR UPDATE OR DELETE ON private_message_user_deletes
            FOR EACH ROW EXECUTE FUNCTION messaging_capture_pair();
    END IF;
END $$;
