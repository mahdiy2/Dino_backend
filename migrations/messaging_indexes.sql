-- Apply individually in autocommit mode after checking available disk space.
-- PostgreSQL concurrent construction avoids blocking normal message writes.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_private_history_v2 ON private_messages
    (sender_username, recipient_username, "timestamp" DESC, id DESC) WHERE deleted_for_everyone IS FALSE;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_group_history_v2 ON group_messages
    (group_id, "timestamp" DESC, id DESC) WHERE deleted_for_everyone IS FALSE;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_private_unread_v2 ON private_messages
    (recipient_username, sender_username, "timestamp", id) WHERE seen_at IS NULL AND deleted_for_everyone IS FALSE;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_group_pending_v2 ON group_message_recipients
    (recipient_username, group_id, message_id) WHERE delivered_at IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_group_dispatch_v2 ON group_message_recipients
    (message_id, id) WHERE delivered_at IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_group_expiry_v2 ON group_messages
    (expires_at, id) WHERE deleted_for_everyone IS FALSE;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_private_pending_v2 ON private_messages
    (recipient_username, "timestamp", id) WHERE delivered_at IS NULL AND deleted_for_everyone IS FALSE;
