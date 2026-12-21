"""Transactional acceptance and at-least-once distribution of canonical messages."""
from contextlib import nullcontext
from functools import lru_cache
from types import SimpleNamespace
from sqlalchemy.orm import aliased
from sqlalchemy import bindparam, exists, func, select, union_all
import logging
import random
import uuid
from time import monotonic
from datetime import datetime, timedelta

from flask import current_app, has_app_context
from sqlalchemy.exc import IntegrityError

from app.db import db
from app.extensions.extensions import socketio
from app.models.chat_message_model import (
    GroupMessage, GroupMessageRecipient, MessageDispatch, PrivateMessage,
    GroupMessageUserDelete, PrivateMessageUserDelete,
)
from app.models.group_model import Group, GroupMember
from app.models.user_model import User
from app.repositories import block_repository, message_repository as repo
from app.services import message_push, policy_service, push_notification_service

log = logging.getLogger(__name__)


class IncompleteAudience(ValueError):
    """Refresh membership and keys before retrying this submission."""


def enabled():
    return has_app_context() and current_app.config.get("DURABLE_MESSAGING", False)


def stage_private(payload, recipient):
    """Join the caller's transaction, including for server-created story mentions."""
    repo._upsert_private_message(payload, recipient, auto_commit=False, insert_only=True)
    db.session.add(MessageDispatch(message_id=payload["message_id"], kind="private"))


class StaleSenderKey(ValueError):
    """The authenticated sender no longer owns the supplied messaging key."""


class RecipientChanged(ValueError):
    """Keep the original operation for recovery. Never retarget by username."""


class StaleRecipientKey(ValueError):
    """Retry with the recipient's current key."""


def confirm_private(sender, recipient, cid, incarnation):
    """Read-only reconciliation for sealed drafts with uncertain recipients."""
    try:
        actor = User.query.filter_by(username=sender).populate_existing().with_for_update(read=True).first()
        if not actor or actor.is_suspended or actor.created_at.isoformat() != incarnation:
            return None
        # Confirmation works during rollback too. Read only the original ACK
        # fields, independent of recipient visibility, reactions and encrypted content.
        row = db.session.query(
            PrivateMessage.message_id, PrivateMessage.timestamp, PrivateMessage.message_type,
        ).filter(
            PrivateMessage.sender_username == sender,
            PrivateMessage.recipient_username == recipient,
            PrivateMessage.client_message_id == cid,
            PrivateMessage.timestamp >= actor.created_at,
        ).order_by(PrivateMessage.id).first()
        if row is None:
            return None
        return dict(message_id=row.message_id, timestamp=repo._format_iso_datetime(row.timestamp),
                    type=row.message_type or "text")
    finally:
        db.session.rollback()


def accept(payload, *, recipient=None, membership_version=None, member_public_keys=None,
           sender_key=None, sender_incarnation=None, recipient_key=None, recipient_incarnation=None,
           authorize_private=None, recipient_binding=None):
    sender = payload["from"]
    group = payload.get("group_id")
    cid = payload["client_message_id"]
    sender_created = None
    lookup = (repo.get_group_message_by_client_message_id if group
              else repo.get_private_message_by_client_message_id)
    try:
        if group:
            # Lock the parent before reading the audience. A new membership must acquire
            # a conflicting FK lock. Existing members and user keys stay stable until commit.
            room = db.session.query(Group.is_public_room).filter(Group.id == group).with_for_update().first()
            if not room:
                raise PermissionError("Membership required")
            members = db.session.query(User.username, User.public_key, User.created_at).join(
                GroupMember, User.id == GroupMember.user_id
            ).filter(GroupMember.group_id == group, User.is_suspended.is_(False)).order_by(
                User.id
            ).with_for_update(read=True, of=[User, GroupMember]).all()
            audience = {name for name, _, _ in members}
            if sender not in audience or (sender_incarnation is not None and not any(
                    name == sender and created.isoformat() == sender_incarnation for name, _, created in members)):
                raise PermissionError("Membership required")
            sender_created = next(created for name, _, created in members if name == sender)
        else:
            # Always acquire both user locks in ID order, even for older senders
            # without key hints. FK checks on a new block must serialize with us.
            users = {u.username: u for u in User.query.filter(
                User.username.in_([sender, recipient])
            ).order_by(User.id).populate_existing().with_for_update().all()}
            actor, peer = users.get(sender), users.get(recipient)
            if not actor or actor.is_suspended or (sender_incarnation is not None and
                    actor.created_at.isoformat() != sender_incarnation):
                raise PermissionError("Account unavailable")
            if recipient_binding is None and (not peer or peer.is_suspended or (recipient_incarnation is not None and
                    peer.created_at.isoformat() != recipient_incarnation)):
                raise ValueError("Recipient unavailable")
            sender_created = actor.created_at
        existing = lookup(sender, group or recipient, cid)
        if existing:
            if repo._parse_iso_datetime(existing["timestamp"]) < sender_created:
                raise PermissionError("Operation belongs to a previous account")
            db.session.rollback()
            return existing, False
        if group:
            keys = {}
            plaintext = repo._is_plaintext_group_payload(payload)
            if plaintext != room.is_public_room:
                raise IncompleteAudience("Room type changed")
            if not plaintext:
                current_keys = {name: key for name, key, _ in members}
                if sender_key is not None and (not sender_key or sender_key != current_keys[sender]):
                    raise StaleSenderKey()
                if member_public_keys is not None and member_public_keys != current_keys:
                    raise IncompleteAudience("Recipient keys changed")
                keys = repo._resolve_group_recipient_keys(payload, sorted(audience))
                if any(not keys.get(name) for name in audience):
                    raise IncompleteAudience("Missing encryption keys for current members")
            repo._upsert_group_message(payload, group, auto_commit=False, insert_only=True)
            if not plaintext:
                repo.store_group_key_records(group, sender, payload["group_key_ref"], keys, auto_commit=False)
            rows = [dict(message_id=payload["message_id"], group_id=group,
                         recipient_username=name, encrypted_key=keys.get(name))
                    for name in sorted(audience - {sender})]
            if rows:
                db.session.execute(GroupMessageRecipient.__table__.insert(), rows)
            db.session.add(MessageDispatch(message_id=payload["message_id"], kind="group",
                                           membership_version=membership_version))
        else:
            # Reconcile a lost ACK above even if the destination has since retired.
            if recipient_binding is not None and (
                    not peer or peer.is_suspended or recipient_binding != policy_service.recipient_binding(peer)):
                raise RecipientChanged()
            if block_repository.has_block_relation(actor.id, peer.id):
                raise PermissionError("Messaging is unavailable because one of you has blocked the other")
            if sender_key is not None and (not sender_key or sender_key != actor.public_key):
                raise StaleSenderKey()
            if recipient_key is not None and (not recipient_key or recipient_key != peer.public_key):
                raise StaleRecipientKey()
            if authorize_private is not None:
                authorize_private(actor, peer)
            stage_private(payload, recipient)
        db.session.commit()
        return payload, True
    except IntegrityError:
        db.session.rollback()
        existing = lookup(sender, group or recipient, cid)
        if existing and sender_created is not None and repo._parse_iso_datetime(existing["timestamp"]) >= sender_created:
            return existing, False
        raise
    except Exception:
        db.session.rollback()
        raise


def claim(limit=16, seconds=60):
    return [(job_id, lease) for job_id, lease, _ in _claim_jobs(limit, seconds)]


def _claim_jobs(limit, seconds):
    now = datetime.utcnow()
    jobs = MessageDispatch.query.filter(
        MessageDispatch.completed_at.is_(None), MessageDispatch.available_at <= now
    ).order_by(MessageDispatch.available_at, MessageDispatch.id).limit(
        min(100, max(1, limit))
    ).with_for_update(skip_locked=True).all()
    result = []
    for job in jobs:
        job.lease = str(uuid.uuid4())
        job.available_at = now + timedelta(seconds=seconds)
        job.attempts += 1
        result.append((job.id, job.lease, job.kind))
    db.session.commit()
    return result


class PushEnqueueFailed(RuntimeError):
    pass


def _push(*args, **kwargs):
    if push_notification_service.enqueue_notification(*args, canonical=True, **kwargs) is False:
        raise PushEnqueueFailed()


@lru_cache(maxsize=2)
def _contact_statement(projected):
    """Cache only a parameterized expression. No session, account or data is retained."""
    owner, contact = bindparam("owner"), bindparam("contact")
    message = PrivateMessage
    visible = (
        message.deleted_for_everyone.is_(False),
        *(exists().where(User.username == name, User.created_at <= message.timestamp,
                         User.is_suspended.is_(False)) for name in (owner, contact)),
        ~exists().where(PrivateMessageUserDelete.message_id == message.message_id,
                        PrivateMessageUserDelete.username == owner),
    )

    def head(sender, recipient):
        candidate = select(message.timestamp, message.id, message.message_type, message.sender_username,
                           message.recipient_username).where(
            message.sender_username == sender, message.recipient_username == recipient, *visible
        ).order_by(message.timestamp.desc(), message.id.desc()).limit(1).subquery()
        return select(candidate)

    heads = union_all(head(contact, owner), head(owner, contact)).subquery()
    statement = select(heads)
    if not projected:
        # Count and heads use one statement snapshot. Keep the optional trigger
        # projection separate so rollout never references an uninstalled table.
        unread = select(func.count(message.id)).where(
            message.sender_username == contact, message.recipient_username == owner,
            message.seen_at.is_(None), *visible).scalar_subquery()
        statement = statement.add_columns(unread.label("unread"))
    return statement.order_by(heads.c.timestamp.desc(), heads.c.id.desc()).limit(1)


def _contact_snapshot(owner, contact):
    projected = enabled() and repo.projected_unread_enabled()
    latest = db.session.execute(_contact_statement(projected), {"owner": owner, "contact": contact}).first()
    if not latest:
        return None
    unread = repo.projected_unread(owner, contact).get(contact, {}).get("count", 0) if projected else latest.unread
    from app.socket_events import _build_contacts_update_payload
    return _build_contacts_update_payload(
        contact=contact, from_username=latest.sender_username, to_username=latest.recipient_username,
        timestamp=repo._format_iso_datetime(latest.timestamp), message_type=latest.message_type,
        has_unread=bool(unread), unread_count=unread,
        sync_reason="incoming_message" if owner == latest.recipient_username else "outgoing_message",
    )


@lru_cache(maxsize=4)
def _room_statement(group, lock):
    when = bindparam("accepted_at")
    query = select(User.username, User.id, User.created_at).where(
        User.username.in_(bindparam("names", expanding=True)), User.created_at <= when,
        User.is_suspended.is_(False))
    if group:
        query = query.join(GroupMember, GroupMember.user_id == User.id).where(
            GroupMember.group_id == bindparam("gid"), GroupMember.joined_at <= when)
    if lock:
        query = query.order_by(User.id).with_for_update(read=True)
    return query


def _rooms(names, timestamp, group_id=None, *, lock=False, bindings=None):
    """Reuse query structure only. Always read live membership and account state."""
    accounts = db.session.execute(_room_statement(group_id is not None, lock),
                                  dict(names=list(names), accepted_at=timestamp, gid=group_id)).all()
    if bindings is not None:
        bindings.update((user.username, policy_service.recipient_binding(user)) for user in accounts)
    return {user.username: policy_service.messaging_room(user) for user in accounts}


def legacy_rooms(names, payload, group_id=None):
    """Rollback gateways also join account rooms. Never guess a missing lifetime."""
    timestamp = repo._parse_optional_iso_datetime(payload.get("timestamp"))
    if timestamp is None:
        return {}
    names = list(dict.fromkeys(names))
    rooms = {}
    for start in range(0, len(names), 100):
        rooms.update(_rooms(names[start:start + 100], timestamp, group_id))
    return rooms


def group_rooms(mid, gid, *, active=False, lock=False):
    """Only original recipients and the sender with uninterrupted membership."""
    from sqlalchemy import or_
    query = db.session.query(User.username, User.id, User.created_at).join(
        GroupMember, GroupMember.user_id == User.id).join(
        GroupMessage, GroupMessage.group_id == GroupMember.group_id).filter(
        GroupMessage.message_id == mid, GroupMessage.group_id == gid,
        User.is_suspended.is_(False), User.created_at <= GroupMessage.timestamp,
        GroupMember.joined_at <= GroupMessage.timestamp,
        or_(User.username == GroupMessage.sender_username, db.session.query(GroupMessageRecipient.id).filter(
            GroupMessageRecipient.message_id == mid,
            GroupMessageRecipient.recipient_username == User.username).exists()))
    if active:
        query = query.filter(GroupMessage.deleted_for_everyone.is_(False), repo._active_group_message_filter(),
            ~db.session.query(GroupMessageUserDelete.id).filter(
                GroupMessageUserDelete.message_id == mid, GroupMessageUserDelete.username == User.username).exists())
    if lock:
        query = query.order_by(User.id).with_for_update(read=True)
    return {user.username: policy_service.messaging_room(user) for user in query}


def reaction_rooms(mid, context):
    if context["scope"] == "group":
        return group_rooms(mid, context["group_id"], active=True, lock=True)
    row = PrivateMessage.query.filter_by(message_id=mid, deleted_for_everyone=False,
        sender_username=context["sender"], recipient_username=context["recipient"]).with_for_update(read=True).first()
    if not row:
        return {}
    hidden = {name for name, in db.session.query(PrivateMessageUserDelete.username).filter_by(message_id=mid)}
    participants = {row.sender_username, row.recipient_username}
    rooms = _rooms(participants, row.timestamp, lock=True)
    if participants != rooms.keys():
        return {}
    return {name: room for name, room in rooms.items() if name not in hidden}


def sender_rooms(changes):
    """Batch sender routing by message ID so a later account cannot receive old receipts."""
    rooms = {}
    for model in (PrivateMessage, GroupMessage):
        ids = [mid for mid, _, gid in changes if (gid is None) == (model is PrivateMessage)]
        if not ids:
            continue
        query = db.session.query(model.message_id, User.id, User.created_at).join(
            User, User.username == model.sender_username).filter(
            model.message_id.in_(ids), User.created_at <= model.timestamp, User.is_suspended.is_(False))
        if model is GroupMessage:
            query = query.join(GroupMember, GroupMember.user_id == User.id).filter(
                GroupMember.group_id == model.group_id, GroupMember.joined_at <= model.timestamp)
        rooms.update((row.message_id, policy_service.messaging_room(row)) for row in query)
    db.session.commit()
    return rooms


@lru_cache(maxsize=1)
def _private_dispatch_statement():
    # Resolve both incarnations and the recipient hide in the same snapshot.
    # Hydrate the encrypted body only in the locked publication query below.
    sender, recipient = aliased(User), aliased(User)
    message = PrivateMessage
    return select(message.sender_username, message.recipient_username, message.timestamp,
                  message.delivered_at, sender.id, sender.created_at, recipient.id, recipient.created_at
    ).select_from(message).join(sender, sender.username == message.sender_username
    ).join(recipient, recipient.username == message.recipient_username).where(
        message.message_id == bindparam("mid"), message.deleted_for_everyone.is_(False),
        sender.is_suspended.is_(False), recipient.is_suspended.is_(False),
        sender.created_at <= message.timestamp, recipient.created_at <= message.timestamp,
        ~exists().where(PrivateMessageUserDelete.message_id == message.message_id,
                        PrivateMessageUserDelete.username == message.recipient_username))


def _private(mid, published=None):
    row = db.session.execute(_private_dispatch_statement(), dict(mid=mid)).first()
    if not row:
        return
    sender, recipient, timestamp, delivered, sid, sender_created, rid, recipient_created = row
    rooms = {
        sender: policy_service.messaging_room(SimpleNamespace(id=sid, created_at=sender_created)),
        recipient: policy_service.messaging_room(SimpleNamespace(id=rid, created_at=recipient_created)),
    }
    pending = delivered is None
    staged = pending and message_push.stage(mid, timestamp, [recipient])
    db.session.commit()
    repo.record_conversation_timestamp(sender, recipient, repo._format_iso_datetime(timestamp))
    if pending:
        # Match delete_message's account-before-message order. Read hides in a
        # new statement after waiting for any concurrent deletion to commit.
        bindings = {}
        locked = _rooms([sender, recipient], timestamp, lock=True, bindings=bindings)
        visible = locked.get(recipient) == rooms[recipient] and sender in locked
        current = PrivateMessage.query.filter_by(message_id=mid, sender_username=sender,
            recipient_username=recipient, timestamp=timestamp, deleted_for_everyone=False,
            delivered_at=None).populate_existing().with_for_update(read=True).first() if visible else None
        if current and not PrivateMessageUserDelete.query.filter_by(message_id=mid, username=recipient).first():
            payload = repo._private_message_to_payload(current)
            payload["peer_binding"] = bindings[sender]
            socketio.emit("new_message", payload, room=rooms[recipient])
        else:
            visible = False
        db.session.commit()
        if visible and not staged:
            _push(recipient, "private", mid, sender=sender)
    # Coalesce only after a successful publish, within this bounded claim batch.
    # A retry in another batch always recomputes from canonical state.
    for owner, contact in ((recipient, sender), (sender, recipient)):
        if owner not in rooms:
            continue
        pair = (rooms[owner], contact)
        if published is not None and pair in published:
            continue
        if _publish_contact(owner, contact, rooms[owner], timestamp) and published is not None:
            published.add(pair)


def _publish_contact(owner, contact, room, timestamp):
    """Serialize a directed pair from snapshot through broker publication."""
    from sqlalchemy import text
    try:
        if db.session.get_bind().dialect.name == "postgresql":
            # Use a separate command before the READ COMMITTED snapshot. Never
            # acquire a second pair lock in this transaction (opposite directions).
            db.session.execute(text("SET LOCAL lock_timeout = '2s'"))
            db.session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:pair, 749202))"),
                               {"pair": room + ":" + contact})
        update = _contact_snapshot(owner, contact)
        current = _rooms([owner], timestamp).get(owner)
        published = update is not None and current == room
        if published:
            socketio.emit("contacts_updated", update, room=room)
        db.session.commit()
        return published
    except Exception:
        db.session.rollback()
        raise


# Stop adding broker calls to a slow transaction after a complete recipient.
# Individual publishes retain their own timeout and can exceed this budget.
_GROUP_PUBLICATION_SECONDS = 0.250


def _group(mid, renew):
    row = GroupMessage.query.filter_by(message_id=mid, deleted_for_everyone=False).first()
    if not row or (row.expires_at and row.expires_at <= datetime.utcnow()):
        return
    gid = row.group_id
    accepted_at = row.timestamp
    key_ref, author = row.group_key_ref, row.sender_username
    timestamp = repo._format_iso_datetime(row.timestamp)
    db.session.commit()
    repo.record_group_conversation_timestamp(gid, timestamp)
    last = 0
    batch_size = 100
    missing_key = False
    while True:
        if not renew():
            return
        batch = GroupMessageRecipient.query.with_entities(
            GroupMessageRecipient.id, GroupMessageRecipient.recipient_username, GroupMessageRecipient.encrypted_key
        ).join(
            User, User.username == GroupMessageRecipient.recipient_username
        ).join(GroupMember, GroupMember.user_id == User.id).filter(
            GroupMember.group_id == gid, GroupMember.joined_at <= accepted_at,
            User.is_suspended.is_(False), User.created_at <= accepted_at, GroupMessageRecipient.message_id == mid,
            GroupMessageRecipient.id > last, GroupMessageRecipient.delivered_at.is_(None),
            ~db.session.query(GroupMessageUserDelete.id).filter(
                GroupMessageUserDelete.message_id == mid, GroupMessageUserDelete.username == User.username
            ).exists(),
        ).order_by(GroupMessageRecipient.id).limit(batch_size).all()
        if not batch:
            break
        last = batch[-1].id
        names = [item.recipient_username for item in batch]
        ready = names
        if key_ref:
            missing = [d.recipient_username for d in batch if not d.encrypted_key]
            if missing:
                available = repo.get_group_key_record_map(gid, author, key_ref, missing)
                ready = [name for name in names if name not in missing or available.get(name)]
        staged = message_push.stage(mid, accepted_at, ready)
        db.session.commit()
        # Re-read canonical content and per-recipient state after committing
        # provider intent. Local deletions also lock the parent message.
        deadline = monotonic() + _GROUP_PUBLICATION_SECONDS
        rooms = _rooms(names, accepted_at, gid, lock=True)
        row = GroupMessage.query.filter_by(message_id=mid, group_id=gid, timestamp=accepted_at,
            deleted_for_everyone=False).filter(repo._active_group_message_filter()).populate_existing().with_for_update(
                read=True).first()
        if not row:
            db.session.commit()
            return
        deliveries = GroupMessageRecipient.query.filter(
            GroupMessageRecipient.id.in_([item.id for item in batch]),
            GroupMessageRecipient.message_id == mid, GroupMessageRecipient.group_id == gid,
            GroupMessageRecipient.recipient_username.in_(rooms.keys()),
            GroupMessageRecipient.delivered_at.is_(None),
            ~db.session.query(GroupMessageUserDelete.id).filter(
                GroupMessageUserDelete.message_id == mid,
                GroupMessageUserDelete.username == GroupMessageRecipient.recipient_username).exists(),
        ).order_by(GroupMessageRecipient.id).populate_existing().with_for_update(read=True).all()
        missing = [d.recipient_username for d in deliveries if not d.encrypted_key]
        fallback = repo.get_group_key_record_map(
            gid, row.sender_username, row.group_key_ref, missing
        ) if row.group_key_ref and missing else {}
        reactions = repo.get_message_reactions(mid)
        published = []
        expiry = row.expires_at
        # Expiring rooms retain per-event deadline checks. The standalone
        # publisher pipelines only non-expiring traffic inside the SQL locks.
        manager = getattr(getattr(socketio, "server", None), "manager", None)
        batch_context = getattr(manager, "publication_batch", None)
        with batch_context() if batch_context and expiry is None else nullcontext():
            for delivery in deliveries:
                if expiry and expiry <= datetime.utcnow():
                    db.session.commit()
                    return
                name = delivery.recipient_username
                key = delivery.encrypted_key or fallback.get(name)
                if row.group_key_ref and not key:
                    missing_key = True
                    continue
                payload = repo._group_message_to_payload(row, name, key, reactions)
                socketio.emit("new_group_message", payload, room=rooms[name])
                if expiry and expiry <= datetime.utcnow():
                    db.session.commit()
                    return
                if expiry:
                    socketio.emit("new_notification", dict(group_id=gid, message_id=mid,
                                  timestamp=timestamp, type=row.message_type, **{"from": author}), room=rooms[name])
                published.append(name)
                if monotonic() >= deadline:
                    # The initial query can include users we have not published to.
                    # Resume from the last completed ID and revalidate the suffix
                    # under a fresh lease, membership snapshot and deletion locks.
                    last = delivery.id
                    batch_size = len(published)
                    break
            if published and not expiry:
                # The hint is identical. Send a single multi-room envelope only to
                # recipients whose individual encrypted event was published.
                targets = [rooms[name] for name in published]
                socketio.emit("new_notification", dict(group_id=gid, message_id=mid,
                              timestamp=timestamp, type=row.message_type, **{"from": author}),
                              room=targets if len(targets) > 1 else targets[0])
        db.session.commit()
        if not staged:
            for name in published:
                if expiry and expiry <= datetime.utcnow():
                    return
                _push(name, "group", mid, group_id=gid)
    if missing_key:
        raise IncompleteAudience("Group delivery awaiting key repair")


def process(job_id, token, *, published=None):
    owned = MessageDispatch.query.filter_by(id=job_id, lease=token, completed_at=None)
    def renew():
        from sqlalchemy import update
        now = datetime.utcnow()
        row = db.session.execute(update(MessageDispatch).where(
            MessageDispatch.id == job_id, MessageDispatch.lease == token,
            MessageDispatch.completed_at.is_(None), MessageDispatch.available_at > now,
        ).values(available_at=now + timedelta(seconds=60)).returning(
            MessageDispatch.attempts, MessageDispatch.kind, MessageDispatch.message_id
        ).execution_options(synchronize_session=False)).first()
        db.session.commit()
        return row

    job = renew()
    if not job:
        return False
    attempts, kind, mid = job
    try:
        if kind == "group":
            _group(mid, renew)
        elif kind == "private":
            _private(mid, published)
        elif kind == "group_read":
            _publish_group_refresh(mid)
        elif kind == "expiry":
            from app.services.public_room_message_expiry_service import publish_expiry
            row = GroupMessage.query.filter_by(message_id=mid, deleted_for_everyone=True).one()
            publish_expiry(row.group_id, mid, row.deleted_at, rooms=group_rooms(mid, row.group_id))
        else:
            raise ValueError("Unknown dispatch type")
        changes = dict(completed_at=datetime.utcnow(), error_class=None)
    except Exception as error:
        db.session.rollback()
        seconds = random.uniform(.5, 1) * min(300, 2 ** min(9, attempts))
        changes = dict(available_at=datetime.utcnow() + timedelta(seconds=seconds),
                       error_class=type(error).__name__)
        log.warning("dispatch_retry job=%d attempt=%d error=%s", job_id, attempts, type(error).__name__)
    updated = owned.filter(MessageDispatch.available_at > datetime.utcnow()).update(
        dict(changes, lease=None), synchronize_session=False)
    db.session.commit()
    return bool(updated and "completed_at" in changes)


def _batch_group_refresh(jobs):
    """Only empty group-list hints can share a publication. Fence each lease independently."""
    from sqlalchemy import tuple_
    active = MessageDispatch.query.filter(
        MessageDispatch.kind == "group_read", MessageDispatch.completed_at.is_(None),
        tuple_(MessageDispatch.id, MessageDispatch.lease).in_(jobs))
    try:
        refs = {ref for ref, in active.filter(MessageDispatch.available_at > datetime.utcnow())
                .with_entities(MessageDispatch.message_id)}
        ids = [_refresh_user_id(ref) for ref in refs]
        rooms = [policy_service.messaging_room(user) for user in
                 User.query.filter(User.id.in_(ids), User.is_suspended.is_(False)).populate_existing()
                 if _group_refresh_ref(user) in refs]
        db.session.commit()
        if rooms:
            socketio.emit("groups_updated", {}, room=rooms if len(rooms) > 1 else rooms[0])
        now = datetime.utcnow()
        active.filter(MessageDispatch.available_at > now).update(
            dict(completed_at=now, error_class=None, lease=None), synchronize_session=False)
        db.session.commit()
        return True
    except Exception:
        # Fall back to the single-job path for per-row backoff and diagnostics.
        # An ambiguous publish may repeat an empty invalidation.
        db.session.rollback()
        return False


def drain():
    jobs = _claim_jobs(16, 60)
    refresh = [(job, lease) for job, lease, kind in jobs if kind == "group_read"]
    batched = len(refresh) > 1 and _batch_group_refresh(refresh)
    published = set()
    for job, lease, kind in jobs:
        if kind != "group_read" or not batched:
            process(job, lease, published=published)
    return len(jobs)


def _refresh_read_contacts(rows, now):
    """Rearm one canonical dispatch per changed peer in the receipt transaction.

    A read also sets delivered_at. The existing private worker therefore only
    refreshes contact summaries, without sending the message or staging a push.
    An already leased snapshot might predate this transaction, so fence it.
    Keep unclaimed failures and their backoff intact.
    """
    if not rows or not enabled():
        return
    selected = {}
    for mid, sender in rows:
        selected.setdefault(sender, mid)
    _queue_refresh("private", sorted(selected.values()), now)


def _group_refresh_ref(actor):
    # A single outstanding group-list invalidation per account, no member list
    # or message body. The incarnation tag prevents delivery after ID reuse.
    return f"groups:{actor.id}:{policy_service.messaging_account(actor)[:32]}"


def _refresh_user_id(reference):
    prefix, uid, _ = reference.split(":")
    if prefix != "groups" or not uid.isdecimal():
        raise ValueError("Invalid group refresh reference")
    return int(uid)


def _publish_group_refresh(reference):
    actor = User.query.filter_by(id=_refresh_user_id(reference), is_suspended=False).populate_existing().first()
    room = policy_service.messaging_room(actor) if actor and reference == _group_refresh_ref(actor) else None
    db.session.commit()
    if room:
        # A stale invalidation is harmless. Only an authenticated group-list
        # request can supply the current membership and unread state.
        socketio.emit("groups_updated", {}, room=room)


def _queue_refresh(kind, references, now):
    if db.session.get_bind().dialect.name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert
    else:
        from sqlalchemy.dialects.postgresql import insert
    values = [dict(message_id=ref, kind=kind, created_at=now, available_at=now) for ref in references]
    table = MessageDispatch.__table__
    db.session.execute(insert(table).values(values).on_conflict_do_update(
        index_elements=[table.c.message_id],
        set_=dict(created_at=now, available_at=now, completed_at=None, lease=None,
                  attempts=0, error_class=None),
        where=(table.c.kind == kind) & (
            table.c.completed_at.isnot(None) | table.c.lease.isnot(None)),
    ))


class ReceiptTermsRequired(ValueError):
    """The authenticated account has not accepted the current terms."""


def receipts(account, ids, read, *, incarnation=None, expected_account=None, require_terms=False,
             private_sender=None, group_id=None, delivered_now=None):
    """Advance only this recipient's rows. Replay after a lost response is a no-op."""
    from sqlalchemy import func, update

    # Read the current incarnation directly under a shared lock. Neither
    # credentials nor public keys are needed to authorize a receipt.
    actor = db.session.query(User.id, User.created_at, User.is_suspended).filter(
        User.username == account).with_for_update(read=True).first()
    if (not actor or actor.is_suspended or
            (expected_account is not None and policy_service.messaging_account(actor) != expected_account) or
            (incarnation is not None and actor.created_at.isoformat() != incarnation)):
        db.session.rollback()
        return None if incarnation is not None or expected_account is not None else []
    if require_terms and policy_service.terms_required(account, account_id=actor.id):
        db.session.rollback()
        raise ReceiptTermsRequired()
    groups = db.session.query(GroupMessageRecipient.group_id).filter(
        GroupMessageRecipient.message_id.in_(ids), GroupMessageRecipient.recipient_username == account)
    if group_id is not None:
        groups = groups.filter(GroupMessageRecipient.group_id == group_id)
    memberships = [] if private_sender is not None else db.session.query(GroupMember.group_id).filter(
        GroupMember.user_id == actor.id, GroupMember.group_id.in_(groups)
    ).order_by(GroupMember.group_id).with_for_update(read=True).all()
    locked_groups = [gid for gid, in memberships]
    now = datetime.utcnow()
    result = []
    for model in (PrivateMessage, GroupMessageRecipient):
        predicates = [
            model.message_id.in_(ids),
            model.recipient_username == account,
            (model.seen_at if read else model.delivered_at).is_(None),
        ]
        if model is PrivateMessage:
            if group_id is not None:
                continue
            if private_sender is not None:
                predicates.append(model.sender_username == private_sender)
            predicates.append(model.deleted_for_everyone.is_(False))
            predicates.extend(repo._private_pending_scope(account))
            destination = model.sender_username
        else:
            if not locked_groups:
                continue
            predicates.append(model.group_id.in_(locked_groups))
            predicates.append(db.session.query(GroupMember.id).join(User).join(
                GroupMessage, GroupMessage.group_id == GroupMember.group_id
            ).filter(
                User.username == account, User.is_suspended.is_(False),
                GroupMember.group_id == model.group_id, GroupMember.joined_at <= GroupMessage.timestamp,
                GroupMessage.message_id == model.message_id, GroupMessage.deleted_for_everyone.is_(False),
                GroupMessage.timestamp >= actor.created_at,
                repo._active_group_message_filter(),
            ).exists())
            predicates.append(~db.session.query(GroupMessageUserDelete.id).filter(
                GroupMessageUserDelete.message_id == model.message_id,
                GroupMessageUserDelete.username == account).exists())
            destination = model.group_id
            if read:
                # Match dispatch's parent-before-recipient lock order. Only
                # first reads can update the parent. Order overlapping batches
                # consistently and retain all recipient visibility predicates.
                eligible = select(model.message_id).where(*predicates).correlate(None)
                db.session.query(GroupMessage.id).filter(
                    GroupMessage.message_id.in_(eligible), GroupMessage.seen_at.is_(None)
                ).order_by(GroupMessage.id).with_for_update().all()
            if read and delivered_now is not None:
                delivered_now.update(mid for mid, in db.session.query(model.message_id).filter(
                    *predicates, model.delivered_at.is_(None)).order_by(model.id).with_for_update())
        changes = dict(delivered_at=func.coalesce(model.delivered_at, now))
        if read:
            changes["seen_at"] = now
        rows = db.session.execute(update(model).where(*predicates).values(**changes).returning(
            model.message_id, destination
        ).execution_options(synchronize_session=False)).all()
        if model is PrivateMessage:
            if read:
                _refresh_read_contacts(rows, now)
            result.extend((mid, sender, None) for mid, sender in rows)
        elif rows:
            group_ids = [mid for mid, _ in rows]
            if read:
                GroupMessage.query.filter(GroupMessage.message_id.in_(group_ids),
                                          GroupMessage.seen_at.is_(None)).update(
                    {"seen_at": now}, synchronize_session=False)
                if enabled():
                    _queue_refresh("group_read", [_group_refresh_ref(actor)], now)
            result.extend(db.session.query(GroupMessage.message_id, GroupMessage.sender_username,
                                           GroupMessage.group_id).filter(GroupMessage.message_id.in_(group_ids)).all())
    db.session.commit()
    return result


def dispatch_health():
    """Aggregate only. No account names, device identifiers or message content."""
    now = datetime.utcnow()
    due = MessageDispatch.available_at <= now
    # All gauges observe the same pending set even as workers retire leases.
    row = db.session.execute(select(
        func.count().label("pending"),
        func.min(MessageDispatch.created_at).label("oldest"),
        func.coalesce(func.max(MessageDispatch.attempts), 0).label("max_attempts"),
        func.count().filter(due).label("due"),
        func.count().filter(due, MessageDispatch.lease.isnot(None)).label("expired_leases"),
        func.count().filter(MessageDispatch.error_class.isnot(None)).label("retrying"),
        func.count().filter(MessageDispatch.error_class == "PushEnqueueFailed").label("push_failures"),
        func.count().filter(MessageDispatch.error_class == "BrokerPublishFailed").label("broker_failures"),
        *(func.count().filter(MessageDispatch.kind == kind).label(f"pending_{kind}")
          for kind in ("private", "group", "group_read", "expiry")),
    ).where(MessageDispatch.completed_at.is_(None))).mappings().one()
    metrics = dict(row)
    oldest = metrics.pop("oldest")
    metrics["oldest_seconds"] = max(0, int((now - oldest).total_seconds())) if oldest else 0
    return metrics


def retry_failed(job_id):
    """Expedite one failed job. Never steal a lease or replay a completed job."""
    updated = MessageDispatch.query.filter(
        MessageDispatch.id == job_id, MessageDispatch.completed_at.is_(None),
        MessageDispatch.lease.is_(None), MessageDispatch.error_class.isnot(None),
    ).update(dict(available_at=datetime.utcnow()), synchronize_session=False)
    db.session.commit()
    return updated == 1


def delete_message(account, incarnation, mid, *, group_id=None, chat_id=None, local=False):
    """Serialize deletion with account and membership changes. Never synthesize a receipt."""
    def reject(code):
        db.session.rollback()
        return code, []

    actor = User.query.filter_by(username=account).with_for_update().first()
    if not actor or actor.is_suspended or actor.created_at.isoformat() != incarnation:
        return reject("account_unavailable")
    if group_id is not None:
        member = GroupMember.query.filter_by(group_id=group_id, user_id=actor.id).with_for_update().first()
        if not member:
            return reject("not_group_member")
        row = GroupMessage.query.filter_by(message_id=mid, group_id=group_id).with_for_update().first()
        if not row or member.joined_at > row.timestamp or actor.created_at > row.timestamp:
            return reject("delete_not_found")
        if row.sender_username != account:
            if not local:
                return reject("delete_forbidden")
            if not GroupMessageRecipient.query.filter_by(message_id=mid, group_id=group_id,
                                                          recipient_username=account).first():
                return reject("delete_not_found")
        deletion = GroupMessageUserDelete
        extra = dict(group_id=group_id)
        targets = {account: policy_service.messaging_room(actor)} if local else group_rooms(mid, group_id)
    else:
        row = PrivateMessage.query.filter_by(message_id=mid).with_for_update().first()
        if not row or row.timestamp < actor.created_at or (account, chat_id) not in (
                (row.sender_username, row.recipient_username), (row.recipient_username, row.sender_username)):
            return reject("delete_not_found")
        deletion = PrivateMessageUserDelete
        extra = {}
        targets = _rooms([account] if local else [account, chat_id], row.timestamp)
    if local:
        if not deletion.query.filter_by(message_id=mid, username=account).first():
            db.session.add(deletion(message_id=mid, username=account, **extra))
    elif not row.deleted_for_everyone:
        row.deleted_for_everyone = True
        row.deleted_at = datetime.utcnow()
    db.session.commit()
    return None, targets
