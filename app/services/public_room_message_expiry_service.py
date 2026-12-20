import threading
from datetime import datetime, timedelta, timezone

from app.extensions.redis_client import redis_client

PUBLIC_ROOM_MESSAGE_TTL_SECONDS = 30 * 60
_EXPIRY_LOCK_PREFIX = "public_room:expiry:lock:"
_scheduled_timers_lock = threading.Lock()
_scheduled_timers = {}


def _parse_iso_datetime(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_iso_datetime(value):
    normalized = value
    if normalized.tzinfo is None:
        normalized = normalized.replace(tzinfo=timezone.utc)
    normalized = normalized.astimezone(timezone.utc)
    return normalized.strftime("%Y-%m-%dT%H:%M:%S.") + f"{normalized.microsecond:06d}Z"


def _cancel_timer(message_id):
    with _scheduled_timers_lock:
        timer = _scheduled_timers.pop(message_id, None)
    if timer is not None:
        timer.cancel()


def _claim_expiry_execution(message_id):
    lock_key = f"{_EXPIRY_LOCK_PREFIX}{message_id}"
    try:
        return bool(redis_client.set(lock_key, "1", nx=True, ex=120))
    except Exception:
        # If the distributed lock is unavailable, still attempt local execution.
        return True


def schedule_public_room_message_expiration(
    *,
    app,
    group_id: int,
    message_id: str,
    expires_at: datetime,
):
    if app is None or not message_id or app.config.get("MESSAGING_EXTERNAL_SCHEDULER"):
        return

    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    expires_at = expires_at.astimezone(timezone.utc)

    _cancel_timer(message_id)

    delay_seconds = max(
        0.0,
        (expires_at - datetime.now(timezone.utc)).total_seconds(),
    )

    def _callback():
        try:
            with app.app_context():
                expire_public_room_message(
                    group_id=group_id,
                    message_id=message_id,
                )
        finally:
            with _scheduled_timers_lock:
                _scheduled_timers.pop(message_id, None)

    timer = threading.Timer(delay_seconds, _callback)
    timer.daemon = True
    with _scheduled_timers_lock:
        _scheduled_timers[message_id] = timer
    timer.start()


def schedule_public_room_message_expiration_from_payload(app, *, group_id: int, payload: dict):
    if not isinstance(payload, dict):
        return

    message_id = (payload.get("message_id") or "").strip()
    if not message_id:
        return

    expires_at = _parse_iso_datetime(payload.get("expires_at"))
    if expires_at is None:
        timestamp = _parse_iso_datetime(payload.get("timestamp"))
        if timestamp is None:
            timestamp = datetime.now(timezone.utc)
        expires_at = timestamp + timedelta(seconds=PUBLIC_ROOM_MESSAGE_TTL_SECONDS)
        payload["expires_at"] = _format_iso_datetime(expires_at)

    schedule_public_room_message_expiration(
        app=app,
        group_id=int(group_id),
        message_id=message_id,
        expires_at=expires_at,
    )


def expire_public_room_message(*, group_id: int, message_id: str):
    if not message_id:
        return False
    if not _claim_expiry_execution(message_id):
        return False

    from app.db import db
    from app.services import durable_messaging
    from app.models.chat_message_model import GroupMessage, MessageDispatch
    from app.repositories import group_repository

    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return False
    if normalized_group_id <= 0:
        return False
    if not group_repository.is_public_room(normalized_group_id):
        return False

    row = (
        GroupMessage.query.filter_by(
            group_id=normalized_group_id,
            message_id=message_id,
        )
        .with_for_update().first()
    )
    if row is None:
        return False
    if row.deleted_for_everyone:
        return False

    now_utc = datetime.now(timezone.utc)
    expires_at = row.expires_at
    if expires_at is not None:
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if expires_at > now_utc:
            return False

    row.deleted_for_everyone = True
    row.deleted_at = now_utc.replace(tzinfo=None)
    durable = durable_messaging.enabled()
    if durable:
        # Expiration supersedes any outstanding delivery of the same message.
        # Revoke the old lease atomically so its worker cannot complete this job.
        job = MessageDispatch.query.filter_by(message_id=message_id).with_for_update().first()
        if job is None:
            job = MessageDispatch(message_id=message_id)
            db.session.add(job)
        job.kind = "expiry"
        job.lease = job.completed_at = job.error_class = None
        job.created_at = job.available_at = row.deleted_at
        job.attempts = 0
    db.session.commit()
    if not durable:
        publish_expiry(normalized_group_id, message_id, now_utc,
                       rooms=durable_messaging.group_rooms(message_id, normalized_group_id))
    return True


def publish_expiry(normalized_group_id, message_id, now_utc, *, rooms=None):
    from app.db import db
    from app.extensions.extensions import socketio
    from app.repositories import group_repository, message_repository

    payload = {
        "group_id": normalized_group_id,
        "message_id": message_id,
        "deleted_by": "system",
        "deleted_at": _format_iso_datetime(now_utc),
        "reason": "expired",
    }
    member_usernames = list(rooms) if rooms is not None else list(group_repository.get_group_member_usernames(normalized_group_id))
    db.session.commit()
    for room in rooms.values() if rooms is not None else [f"group_{normalized_group_id}"]:
        socketio.emit("group_message_deleted", payload, room=room)
    message_repository.cache_group_expiry(member_usernames, normalized_group_id, message_id, payload, rooms=rooms)
    return True


def bootstrap_public_room_message_expirations(app):
    from app.models.chat_message_model import GroupMessage
    from app.models.group_model import Group

    public_group_ids = [
        row[0]
        for row in (
            Group.query.with_entities(Group.id)
            .filter(Group.is_public_room.is_(True))
            .all()
        )
    ]
    if not public_group_ids:
        return

    rows = (
        GroupMessage.query
        .with_entities(
            GroupMessage.group_id,
            GroupMessage.message_id,
            GroupMessage.timestamp,
            GroupMessage.expires_at,
        )
        .filter(
            GroupMessage.group_id.in_(public_group_ids),
            GroupMessage.deleted_for_everyone.is_(False),
        )
        .all()
    )
    now_utc = datetime.now(timezone.utc)
    for row in rows:
        expires_at = row.expires_at
        if expires_at is None:
            ts = row.timestamp
            if ts is None:
                ts = now_utc.replace(tzinfo=None)
            if ts.tzinfo is None:
                expires_at = ts.replace(tzinfo=timezone.utc) + timedelta(
                    seconds=PUBLIC_ROOM_MESSAGE_TTL_SECONDS,
                )
            else:
                expires_at = ts.astimezone(timezone.utc) + timedelta(
                    seconds=PUBLIC_ROOM_MESSAGE_TTL_SECONDS,
                )
        else:
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)

        if expires_at <= now_utc:
            expire_public_room_message(
                group_id=row.group_id,
                message_id=row.message_id,
            )
            continue

        schedule_public_room_message_expiration(
            app=app,
            group_id=row.group_id,
            message_id=row.message_id,
            expires_at=expires_at,
        )

def expire_due_batch(limit=100):
    """Sweep committed deadlines, including pre-expiry-column public messages."""
    from sqlalchemy import and_, or_
    from app.db import db
    from app.models.chat_message_model import GroupMessage
    from app.models.group_model import Group

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    due = (db.session.query(GroupMessage.group_id, GroupMessage.message_id)
           .join(Group, Group.id == GroupMessage.group_id)
           .filter(Group.is_public_room.is_(True), GroupMessage.deleted_for_everyone.is_(False),
                   or_(GroupMessage.expires_at <= now,
                       and_(GroupMessage.expires_at.is_(None),
                            GroupMessage.timestamp <= now - timedelta(seconds=PUBLIC_ROOM_MESSAGE_TTL_SECONDS))))
           .order_by(GroupMessage.expires_at, GroupMessage.id)
           .limit(max(1, min(500, limit))).all())
    db.session.remove()
    count = 0
    for gid, mid in due:
        try:
            count += int(expire_public_room_message(group_id=gid, message_id=mid))
        finally:
            db.session.remove()
    return count
