"""Finite-lived provider work. Redis loss cannot discard an unexpired push intent."""
import random
import uuid
from datetime import datetime, timedelta, timezone

from flask import current_app
from sqlalchemy import exists

from app.db import db
from app.models.chat_message_model import (
    GroupMessage, GroupMessageRecipient, GroupMessageUserDelete, MessagePush,
    PrivateMessage, PrivateMessageUserDelete,
)
from app.models.group_model import GroupMember
from app.models.user_model import User


def stage(mid, timestamp, names):
    """Stage durable work in the dispatch transaction before publication."""
    from app.services import fcm
    fcm.chat(mid, timestamp, names)
    if not current_app.config.get("MESSAGING_DURABLE_PUSH"):
        return False
    from app.services import apns_service, web_push_service
    providers = []
    if not apns_service.outbox_enabled() and apns_service._configuration():
        providers.append("apns")
    if web_push_service._sender_config():
        providers.append("web")
    now = datetime.utcnow()
    expires = timestamp + timedelta(seconds=300)
    if not providers or expires <= now or not names:
        return True
    targets = db.session.query(User.id).filter(
        User.username.in_(names), User.is_suspended.is_(False), User.created_at <= timestamp
    ).all()
    rows = [dict(message_id=mid, recipient_id=uid, provider=provider,
                 expires_at=expires, available_at=now) for uid, in targets for provider in providers]
    if rows:
        if db.engine.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert
        else:
            from sqlalchemy.dialects.postgresql import insert
        db.session.execute(insert(MessagePush.__table__).values(rows).on_conflict_do_nothing(
            index_elements=["message_id", "recipient_id", "provider"]))
    return True


def claim():
    now = datetime.utcnow()
    job = MessagePush.query.filter(
        MessagePush.completed_at.is_(None), MessagePush.available_at <= now
    ).order_by(MessagePush.available_at, MessagePush.id).with_for_update(skip_locked=True).first()
    if not job:
        db.session.rollback()
        return None
    job.lease = str(uuid.uuid4())
    job.attempts += 1
    job.available_at = now + timedelta(seconds=60)
    result = job.id, job.lease
    db.session.commit()
    return result


def _notification(job):
    account = db.session.get(User, job.recipient_id)
    return canonical_notification(account, job.message_id)


def canonical_notification(account, mid):
    if not account or account.is_suspended:
        return None
    name = account.username
    private = PrivateMessage.query.filter_by(message_id=mid, recipient_username=name,
        deleted_for_everyone=False, delivered_at=None).filter(
        PrivateMessage.timestamp >= account.created_at,
        exists().where(User.username == PrivateMessage.sender_username,
                       User.created_at <= PrivateMessage.timestamp, User.is_suspended.is_(False)),
        ~exists().where(PrivateMessageUserDelete.message_id == mid, PrivateMessageUserDelete.username == name)
    ).first()
    if private:
        return dict(account=name, eventId=mid, kind="private", sender=private.sender_username)
    group = GroupMessage.query.join(GroupMessageRecipient,
        GroupMessageRecipient.message_id == GroupMessage.message_id
    ).join(GroupMember, GroupMember.group_id == GroupMessage.group_id).filter(
        GroupMessage.message_id == mid, GroupMessage.timestamp >= account.created_at,
        GroupMessage.deleted_for_everyone.is_(False),
        (GroupMessage.expires_at.is_(None) | (GroupMessage.expires_at > datetime.utcnow())),
        GroupMember.user_id == account.id, GroupMember.joined_at <= GroupMessage.timestamp,
        GroupMessageRecipient.recipient_username == name, GroupMessageRecipient.delivered_at.is_(None),
        ~exists().where(GroupMessageUserDelete.message_id == mid, GroupMessageUserDelete.username == name)
    ).first()
    if group:
        return dict(account=name, eventId=mid, kind="group", groupId=group.group_id)
    return None


def process(job_id, token):
    from app.services import apns_service, web_push_service
    owned = MessagePush.query.filter_by(id=job_id, lease=token, completed_at=None)
    job = owned.filter(MessagePush.available_at > datetime.utcnow()).first()
    if not job:
        db.session.rollback()
        return False
    attempts, expires, provider = job.attempts, job.expires_at, job.provider
    try:
        notification = _notification(job) if expires > datetime.utcnow() else None
        db.session.commit()
        if notification:
            service = {"apns": apns_service, "web": web_push_service}[provider]
            configured = service._configuration() if provider == "apns" else service._sender_config()
            if not configured:
                raise RuntimeError("Push provider unavailable")
            service.process_notification_task(dict(notification=notification, canonical=True,
                expires_at=int(expires.replace(tzinfo=timezone.utc).timestamp())))
        changes = dict(completed_at=datetime.utcnow(), error_class=None)
    except Exception as error:
        db.session.rollback()
        delay = random.uniform(.5, 1) * min(60, 2 ** min(attempts, 6))
        changes = dict(available_at=min(expires, datetime.utcnow() + timedelta(seconds=delay)),
                       error_class=type(error).__name__)
        current_app.logger.warning("message_push_retry job=%d attempt=%d class=%s",
                                   job_id, attempts, type(error).__name__)
    updated = owned.filter(MessagePush.available_at > datetime.utcnow()).update(
        dict(changes, lease=None), synchronize_session=False)
    db.session.commit()
    return bool(updated and "completed_at" in changes)


def health():
    from sqlalchemy import func
    now = datetime.utcnow()
    pending = MessagePush.query.filter(MessagePush.completed_at.is_(None))
    total, expired, abandoned, retries, oldest = pending.with_entities(
        func.count(), func.count().filter(MessagePush.expires_at <= now),
        func.count().filter(MessagePush.lease.isnot(None), MessagePush.available_at <= now),
        func.count().filter(MessagePush.error_class.isnot(None)), func.min(MessagePush.expires_at)
    ).one()
    return dict(pending=total, expired=expired, expired_leases=abandoned, retrying=retries,
                min_seconds_left=int((oldest-now).total_seconds()) if oldest else None)


def prune_completed(retain_days, limit=500):
    """One bounded operator-requested batch. Preserve dedupe until after push expiry."""
    if retain_days < 1 or not 1 <= limit <= 1000:
        raise ValueError("Invalid retention window or batch size")
    now = datetime.utcnow()
    eligible = MessagePush.query.filter(
        MessagePush.completed_at < now - timedelta(days=retain_days),
        MessagePush.expires_at <= now, MessagePush.lease.is_(None),
    )
    ids = [row.id for row in eligible.with_entities(MessagePush.id)
           .order_by(MessagePush.completed_at, MessagePush.id)
           .limit(limit).with_for_update(skip_locked=True).all()]
    count = eligible.filter(MessagePush.id.in_(ids)).delete(synchronize_session=False) if ids else 0
    db.session.commit()
    return count
