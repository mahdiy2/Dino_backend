"""PostgreSQL changed-message feed. Only committed changes receive a cursor position."""
from flask import current_app
from itsdangerous import URLSafeSerializer, BadData
from sqlalchemy import and_, case, or_, text

from app.db import db
from app.models.chat_message_model import (
    PrivateMessage as P, GroupMessage as G, GroupMessageRecipient as R,
    PrivateMessageUserDelete as PD, GroupMessageUserDelete as GD,
)
from app.models.user_model import User
from app.models.group_model import GroupMember
from app.repositories import message_repository as repo


class SyncAccountUnavailable(ValueError):
    """The authenticated account changed before the page lock was acquired."""


def page(account, cursor=None, limit=100, *, expected_account=None):
    from app.services.policy_service import messaging_account, recipient_binding
    user = User.query.filter_by(username=account, is_suspended=False).populate_existing().with_for_update(read=True).first()
    if not user or (expected_account is not None and messaging_account(user) != expected_account):
        db.session.rollback()
        raise SyncAccountUnavailable("Account unavailable")
    uid = user.id
    codec = URLSafeSerializer(current_app.config["JWT_SECRET_KEY"], salt="message-sync-v2")
    after = 0
    if cursor:
        try:
            owner, after = codec.loads(cursor)
            if uid != owner or not isinstance(after, int) or after < 0:
                raise ValueError()
        except (BadData, ValueError, TypeError) as exc:
            raise ValueError("Invalid sync cursor") from exc
    limit = min(100, max(1, int(limit)))
    params = dict(uid=uid, after=after, size=limit+1)
    # A sequence allocated by the original writer could commit behind the cursor.
    # Serialize numbering per account, after commit, and skip rows being modified.
    db.session.execute(text("SELECT pg_advisory_xact_lock(749201, :uid)"), params)
    db.session.execute(text("""
        WITH dirty AS (
            SELECT message_id FROM messaging_changes
            WHERE account_id=:uid AND position IS NULL
            ORDER BY message_id LIMIT :size FOR UPDATE SKIP LOCKED
        )
        UPDATE messaging_changes c SET position=nextval('messaging_change_position')
        FROM dirty d WHERE c.account_id=:uid AND c.message_id=d.message_id
    """), params)
    rows = db.session.execute(text("""
        SELECT message_id, position FROM messaging_changes
        WHERE account_id=:uid AND position>:after ORDER BY position LIMIT :size
    """), params).all()
    ids = [row.message_id for row in rows[:limit]]
    changes = {}
    if ids:
        reactions = repo.get_message_reactions_bulk(ids)
        peer = case((P.sender_username == account, P.recipient_username), else_=P.sender_username)
        # Keep the canonical row so a retired peer cannot turn into a tombstone.
        private = db.session.query(P, User.id, User.created_at).outerjoin(User, and_(
            User.username == peer, User.created_at <= P.timestamp,
        )).filter(
            P.message_id.in_(ids), P.deleted_for_everyone.is_(False), P.timestamp >= user.created_at,
            or_(P.sender_username == account, P.recipient_username == account),
            ~db.session.query(PD.id).filter(PD.username == account, PD.message_id == P.message_id).exists(),
        ).all()
        for record in private:
            row, peer_id, _ = record
            mid = row.message_id
            if peer_id is None:
                # The original peer's key binding no longer exists. Older v2
                # clients also skip this marker without erasing their history.
                changes[mid] = dict(message_id=mid, key_unavailable=True)
                continue
            payload = repo._private_message_to_payload_for_viewer(row, account, reactions[mid])
            if not payload.get("encrypted_key"):
                changes[mid] = dict(message_id=mid, key_unavailable=True)
                continue
            payload.update(peer_binding=recipient_binding(record), to=row.recipient_username, delivered=bool(row.delivered_at), read=bool(row.seen_at))
            changes[mid] = payload
        group = db.session.query(G, R).join(GroupMember, and_(
            GroupMember.group_id == G.group_id, GroupMember.user_id == uid,
            GroupMember.joined_at <= G.timestamp,
        )).outerjoin(R, and_(R.message_id == G.message_id, R.recipient_username == account)).filter(
            G.message_id.in_(ids), G.timestamp >= user.created_at, G.deleted_for_everyone.is_(False), repo._active_group_message_filter(),
            or_(G.sender_username == account, R.id.is_not(None)),
            ~db.session.query(GD.id).filter(GD.username == account, GD.message_id == G.message_id).exists(),
        ).all()
        sent = [row.message_id for row, _ in group if row.sender_username == account]
        delivered = set(repo.get_group_delivered_message_ids_for_sync(sent))
        for row, recipient in group:
            mid = row.message_id
            key = recipient.encrypted_key if recipient else row.sender_encrypted_key
            # Legacy recipient rows may only have a key in the scoped key table.
            payload = repo._group_message_to_payload(row, account, key, reactions[mid])
            if row.group_key_ref and not payload.get("encrypted_key"):
                # Missing material is not a deletion. A repaired recipient row
                # triggers a fresh change without erasing a device's good copy.
                changes[mid] = dict(message_id=mid, key_unavailable=True)
                continue
            payload.update(delivered=bool(recipient.delivered_at) if recipient else mid in delivered,
                           read=bool(recipient.seen_at) if recipient else bool(row.seen_at))
            changes[mid] = payload
    db.session.commit()
    return dict(version=2, changes=[changes.get(mid, dict(message_id=mid, deleted=True)) for mid in ids],
                has_more=len(rows)>limit, cursor=codec.dumps([uid, rows[len(ids)-1].position if ids else after]))
