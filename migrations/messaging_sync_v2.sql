-- PostgreSQL. Apply in one transaction. Only IDs are indexed, never duplicate message bodies.
CREATE SEQUENCE IF NOT EXISTS messaging_change_position AS bigint;
CREATE TABLE IF NOT EXISTS messaging_changes (
    account_id integer NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    message_id varchar(64) NOT NULL,
    kind text NOT NULL CHECK (kind IN ('private','group')),
    position bigint,
    PRIMARY KEY (account_id, message_id)
);
CREATE INDEX IF NOT EXISTS ix_messaging_changes_page ON messaging_changes(account_id, position);
CREATE INDEX IF NOT EXISTS ix_messaging_dirty ON messaging_changes(account_id, message_id) WHERE position IS NULL;

CREATE OR REPLACE FUNCTION messaging_dirty(mid text, scope text, names text[])
RETURNS void LANGUAGE sql AS $$
    INSERT INTO messaging_changes(account_id,message_id,kind)
    SELECT id,mid,scope FROM users WHERE username = ANY(names) ORDER BY id
    ON CONFLICT(account_id,message_id) DO UPDATE SET position = NULL
$$;

CREATE OR REPLACE FUNCTION messaging_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    mid text;
    names text[];
    author text;
BEGIN
    mid := CASE WHEN TG_OP = 'DELETE' THEN OLD.message_id ELSE NEW.message_id END;
    IF TG_TABLE_NAME = 'private_messages' THEN
        IF TG_OP = 'DELETE' THEN
            names := ARRAY[OLD.sender_username, OLD.recipient_username];
        ELSE
            names := ARRAY[NEW.sender_username, NEW.recipient_username];
        END IF;
        PERFORM messaging_dirty(mid, 'private', names);
    ELSIF TG_TABLE_NAME = 'group_message_recipients' THEN
        SELECT sender_username INTO author FROM group_messages WHERE message_id=mid;
        IF TG_OP = 'DELETE' THEN
            names := ARRAY[OLD.recipient_username, author];
        ELSIF TG_OP = 'INSERT' THEN
            names := ARRAY[NEW.recipient_username];
        ELSE
            names := ARRAY[NEW.recipient_username, author];
        END IF;
        PERFORM messaging_dirty(mid, 'group', names);
    ELSIF TG_TABLE_NAME = 'private_message_user_deletes' THEN
        PERFORM messaging_dirty(mid, 'private', ARRAY[NEW.username]::text[]);
    ELSIF TG_TABLE_NAME = 'group_message_user_deletes' THEN
        PERFORM messaging_dirty(mid, 'group', ARRAY[NEW.username]::text[]);
    ELSE
        IF TG_TABLE_NAME = 'message_reactions' THEN
            SELECT ARRAY[sender_username,recipient_username] INTO names FROM private_messages WHERE message_id=mid;
            IF FOUND THEN
                PERFORM messaging_dirty(mid, 'private', names);
                RETURN NULL;
            END IF;
        END IF;
        IF TG_TABLE_NAME = 'group_messages' AND TG_OP = 'DELETE' THEN
            author := OLD.sender_username;
        ELSE
            SELECT sender_username INTO author FROM group_messages WHERE message_id=mid;
        END IF;
        SELECT array_agg(recipient_username) INTO names FROM group_message_recipients WHERE message_id=mid;
        PERFORM messaging_dirty(mid, 'group', array_append(names, author));
    END IF;
    RETURN NULL;
END $$;

DO $$
DECLARE
    rel text;
    operations text;
BEGIN
    FOREACH rel IN ARRAY ARRAY['private_messages','group_messages','group_message_recipients',
                               'private_message_user_deletes','group_message_user_deletes','message_reactions']
    LOOP
        operations := CASE WHEN rel LIKE '%user_deletes' THEN 'INSERT' ELSE 'INSERT OR UPDATE OR DELETE' END;
        IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=rel::regclass AND tgname='capture_message_v2') THEN
            EXECUTE format('CREATE TRIGGER capture_message_v2 AFTER %s ON %I FOR EACH ROW EXECUTE FUNCTION messaging_capture()', operations, rel);
        END IF;
    END LOOP;
END $$;

-- Revocation must reach devices that already advanced beyond the group's history.
CREATE OR REPLACE FUNCTION messaging_membership_removed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE messaging_changes c SET position = NULL
    FROM group_messages g
    WHERE c.account_id = OLD.user_id AND c.kind = 'group'
      AND g.group_id = OLD.group_id AND g.message_id = c.message_id
      AND c.position IS NOT NULL;
    RETURN NULL;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='group_members'::regclass
                   AND tgname='capture_membership_removal_v2') THEN
        CREATE TRIGGER capture_membership_removal_v2 AFTER DELETE ON group_members
            FOR EACH ROW EXECUTE FUNCTION messaging_membership_removed();
    END IF;
END $$;
