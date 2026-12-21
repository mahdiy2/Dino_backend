from flask import current_app, has_request_context, request, session
import logging
import math
from functools import wraps
from sqlalchemy.exc import OperationalError, TimeoutError as PoolTimeout
import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4
from flask_jwt_extended import decode_token
from flask_socketio import emit, join_room

from app.extensions.extensions import socketio
from app.browser_socket import BROWSER_SOCKET_ACCOUNT, BROWSER_SOCKET_USERNAME
from app.extensions import redis_client as redis_module
from app.services import message_service, policy_service, durable_messaging
from app.services import activity_notification_service
from app.services import async_task_service
from app.services import group_notification_service
from app.services import notification_service, push_notification_service
from app.services.group_delivery_guard import GroupDeliveryGuard

logger = logging.getLogger(__name__)

_registered = False
_user_sids = {}
_sid_group_rooms = {}
_presence_state_lock = threading.Lock()
# Presence is advisory. Never queue a disconnect storm ahead of durable writes.
_presence_broadcast_slots = threading.BoundedSemaphore(2)
_presence_maintenance_started = False
_typing_windows = {}
_sync_lock = threading.Lock()
_sync_active = set()
# Bound SQL concurrency before checkout. A saturated gateway must never
# confirm an uncommitted batch. Clients retain and replay unconfirmed IDs.
_receipt_slots = threading.BoundedSemaphore(2)


def _allow_typing(sid, group_id, typing):
    # Bound SQL work even when a client alternates groups or toggles rapidly.
    now = time.monotonic()
    with _presence_state_lock:
        start, count, previous, last = _typing_windows.get(sid, (now, 0, None, 0))
        if now - start >= 1:
            start, count = now, 0
        if count >= 6 or (previous == (group_id, typing) and now - last < .75):
            return False
        _typing_windows[sid] = (start, count + 1, (group_id, typing), now)
        return True


PRESENCE_ONLINE_USERS_KEY = "presence:online_users"
PRESENCE_RECENTLY_ONLINE_KEY = "presence:recently_online"
PRESENCE_CONNECTIONS_PREFIX = "presence:connections:"
PRESENCE_CONNECTION_TOKEN_PREFIX = "presence:connection_token:"
_PROCESS_INSTANCE_ID = uuid4().hex
_presence_connection_ttl_seconds = 75
_presence_heartbeat_interval_seconds = 20
_presence_cleanup_batch_size = 200


def _extract_access_token(auth):
    if isinstance(auth, dict):
        token = auth.get("token") or auth.get("access_token")
        if token:
            return token

    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        return auth_header.split(" ", 1)[1].strip()

    return request.args.get("token")


def _presence_client():
    return redis_module.redis_client


def _normalize_username(username):
    if not isinstance(username, str):
        return ""
    return username.strip()


def _decode_redis_value(value):
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except Exception:
            return ""
    if isinstance(value, str):
        return value
    return ""


def _presence_connections_key(username):
    return f"{PRESENCE_CONNECTIONS_PREFIX}{username}"


def _presence_connection_token_key(token):
    return f"{PRESENCE_CONNECTION_TOKEN_PREFIX}{token}"


def _presence_connection_token(sid):
    if not isinstance(sid, str) or not sid.strip():
        return ""
    return f"{_PROCESS_INSTANCE_ID}:{sid.strip()}"


def _build_profile_image_url(image_object_name):
    if not isinstance(image_object_name, str) or not image_object_name.strip():
        return None
    normalized_name = image_object_name.strip()
    base_url = current_app.config.get("APP_PUBLIC_BASE_URL", "").rstrip("/")
    if not base_url and has_request_context():
        base_url = request.url_root.rstrip("/")
    if normalized_name.startswith("static/"):
        return f"{base_url}/{normalized_name}" if base_url else f"/{normalized_name}"
    return f"{base_url}/media/{normalized_name}" if base_url else f"/media/{normalized_name}"


def _resolve_positive_int(value, default_value, minimum):
    try:
        parsed_value = int(value)
    except (TypeError, ValueError):
        parsed_value = default_value
    return max(minimum, parsed_value)


# Validate ownership at removal time. A heartbeat may have renewed the token
# after SMEMBERS, or a new connection may have appeared since the last batch.
_PRUNE_CONNECTIONS = """
for i=3,#KEYS do
    if redis.call('GET', KEYS[i]) ~= ARGV[1] then
        redis.call('SREM', KEYS[1], ARGV[i-1])
    end
end
local active = redis.call('SCARD', KEYS[1])
if active == 0 then
    redis.call('SREM', KEYS[2], ARGV[1])
else
    redis.call('SADD', KEYS[2], ARGV[1])
end
return active
"""


def _cleanup_user_connection_tokens(username):
    normalized_username = _normalize_username(username)
    if not normalized_username:
        return 0

    try:
        client = _presence_client()
        connections_key = _presence_connections_key(normalized_username)
        raw_tokens = list(client.smembers(connections_key) or ())
        if hasattr(client, "eval"):
            for start in range(0, max(1, len(raw_tokens)), 100):
                batch = raw_tokens[start:start + 100]
                keys = [_presence_connection_token_key(_decode_redis_value(raw)) for raw in batch]
                active = client.eval(_PRUNE_CONNECTIONS, 2 + len(keys), connections_key,
                                     PRESENCE_ONLINE_USERS_KEY, *keys, normalized_username, *batch)
            return int(active)

        # Compatibility for lightweight Redis adapters without scripting.
        with client.pipeline(transaction=False) as pipe:
            for raw in raw_tokens:
                pipe.get(_presence_connection_token_key(_decode_redis_value(raw)))
            owners = pipe.execute()
        stale = [raw for raw, owner in zip(raw_tokens, owners)
                 if _decode_redis_value(owner) != normalized_username]
        if stale:
            client.srem(connections_key, *stale)
        active = int(client.scard(connections_key) or 0)
        if active:
            client.sadd(PRESENCE_ONLINE_USERS_KEY, normalized_username)
        else:
            client.srem(PRESENCE_ONLINE_USERS_KEY, normalized_username)
        return active
    except Exception as exc:
        logger.warning("presence_cleanup_failed class=%s", type(exc).__name__)
        return 0


def _refresh_presence_connection(username, sid, touch_recently_online=True):
    normalized_username = _normalize_username(username)
    connection_token = _presence_connection_token(sid)
    if not normalized_username or not connection_token:
        return False

    try:
        client = _presence_client()
        with client.pipeline(transaction=True) as pipe:
            pipe.setex(_presence_connection_token_key(connection_token),
                       _presence_connection_ttl_seconds, normalized_username)
            pipe.sadd(_presence_connections_key(normalized_username), connection_token)
            pipe.sadd(PRESENCE_ONLINE_USERS_KEY, normalized_username)
            pipe.execute()
        if touch_recently_online:
            _touch_recently_online(normalized_username)
        return True
    except Exception as exc:
        logger.warning("presence_refresh_failed class=%s", type(exc).__name__)
        return False


def _set_user_online(username, sid):
    normalized_username = _normalize_username(username)
    if not normalized_username:
        return False

    active_before = _cleanup_user_connection_tokens(normalized_username)
    refreshed = _refresh_presence_connection(normalized_username, sid)
    if not refreshed:
        return False
    active_after = _cleanup_user_connection_tokens(normalized_username)
    return active_before <= 0 < active_after


def _set_user_offline(username, sid):
    normalized_username = _normalize_username(username)
    connection_token = _presence_connection_token(sid)
    if not normalized_username:
        return False

    active_before = _cleanup_user_connection_tokens(normalized_username)
    try:
        client = _presence_client()
        if connection_token:
            with client.pipeline(transaction=True) as pipe:
                pipe.srem(_presence_connections_key(normalized_username), connection_token)
                pipe.delete(_presence_connection_token_key(connection_token))
                pipe.execute()
        _touch_recently_online(normalized_username)
        active_after = _cleanup_user_connection_tokens(normalized_username)
        return active_before > 0 and active_after <= 0
    except Exception as exc:
        logger.warning("presence_offline_failed class=%s", type(exc).__name__)
        return False


def _account_socket_ids(username):
    """Include remote sockets only while their expiring owner record agrees."""
    username = _normalize_username(username)
    if not username:
        return set()
    with _presence_state_lock:
        sids = set(_user_sids.get(username, ()))
    try:
        client = _presence_client()
        tokens = []
        with client.pipeline(transaction=False) as pipe:
            for raw in client.smembers(_presence_connections_key(username)):
                token = _decode_redis_value(raw)
                instance, _, sid = token.partition(":")
                if (not instance or instance == _PROCESS_INSTANCE_ID or not sid
                        or ":" in sid or sid.strip() != sid):
                    continue
                tokens.append(sid)
                pipe.get(_presence_connection_token_key(token))
            owners = pipe.execute()
        for sid, owner in zip(tokens, owners):
            if _decode_redis_value(owner) == username:
                sids.add(sid)
    except Exception:
        logger.warning("Remote socket ownership lookup unavailable")
    return sids


def disconnect_account_sockets(username):
    for sid in _account_socket_ids(username):
        try:
            socketio.server.disconnect(sid, namespace="/")
        except Exception:
            logger.exception("Unable to disconnect account socket")


def _register_user_sid(username, sid):
    if not username or not sid:
        return
    with _presence_state_lock:
        sid_set = _user_sids.setdefault(username, set())
        sid_set.add(sid)


def _unregister_user_sid(username, sid):
    if not sid:
        return

    if username:
        with _presence_state_lock:
            sid_set = _user_sids.get(username)
            if not sid_set:
                return
            sid_set.discard(sid)
            if not sid_set:
                _user_sids.pop(username, None)
        return

    with _presence_state_lock:
        stale_usernames = []
        for known_username, sid_set in _user_sids.items():
            sid_set.discard(sid)
            if not sid_set:
                stale_usernames.append(known_username)
        for stale_username in stale_usernames:
            _user_sids.pop(stale_username, None)


def _track_group_room_join(sid, group_id):
    if not sid:
        return
    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return
    if normalized_group_id <= 0:
        return

    with _presence_state_lock:
        memberships = _sid_group_rooms.setdefault(sid, set())
        memberships.add(normalized_group_id)


def _track_group_room_leave(sid, group_id):
    if not sid:
        return
    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return
    if normalized_group_id <= 0:
        return

    with _presence_state_lock:
        memberships = _sid_group_rooms.get(sid)
        if not memberships:
            return
        memberships.discard(normalized_group_id)
        if not memberships:
            _sid_group_rooms.pop(sid, None)


def _authorized_group_sids(username, group_id, *, account_room=None):
    normalized_username = _normalize_username(username)
    if not normalized_username:
        return []

    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return []
    if normalized_group_id <= 0:
        return []

    with _presence_state_lock:
        sids = list(_user_sids.get(normalized_username, set()))
        sid_group_rooms_snapshot = {
            sid: set(_sid_group_rooms.get(sid, set()))
            for sid in sids
        }
    required_rooms = {f"group_{normalized_group_id}"}
    if account_room:
        required_rooms.add(account_room)
    return [
        sid
        for sid in sids
        if normalized_group_id in sid_group_rooms_snapshot.get(sid, set())
        # A Redis manager can remove a room without calling our local helper.
        and required_rooms.issubset(socketio.server.rooms(sid, namespace="/"))
    ]


def emit_group_event_to_members(group_id, event_name, payload, exclude_usernames=None):
    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return 0

    excluded = {
        username.strip()
        for username in (exclude_usernames or [])
        if isinstance(username, str) and username.strip()
    }

    from app.repositories import group_repository

    dispatched = 0
    member_usernames = list(dict.fromkeys(
        group_repository.get_group_member_usernames(normalized_group_id)
    ))
    for member_username in member_usernames:
        if member_username in excluded:
            continue
        socketio.emit(event_name, payload, room=member_username)
        dispatched += 1
    return dispatched


def evict_user_from_group_room(username, group_id, *, reason="membership_removed", notify=True):
    if not isinstance(username, str) or not username.strip():
        return 0

    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return 0

    normalized_username = username.strip()
    room_name = f"group_{normalized_group_id}"
    sids = _account_socket_ids(normalized_username)
    evicted = 0
    for sid in sids:
        try:
            socketio.server.leave_room(sid, room_name, namespace="/")
            _track_group_room_leave(sid, normalized_group_id)
            evicted += 1
        except Exception as exc:
            logger.warning("room_eviction_failed class=%s", type(exc).__name__)

    if notify:
        socketio.emit(
            "group_membership_revoked",
            {
                "group_id": normalized_group_id,
                "reason": reason,
            },
            room=normalized_username,
        )

    return evicted


def is_user_online(username):
    normalized_username = _normalize_username(username)
    if not normalized_username:
        return False

    return _cleanup_user_connection_tokens(normalized_username) > 0


def get_users_online_status(usernames):
    if not isinstance(usernames, (list, tuple, set)):
        return {}

    normalized = []
    seen = set()
    for raw_username in usernames:
        username = _normalize_username(raw_username)
        if not username or username in seen:
            continue
        seen.add(username)
        normalized.append(username)

    if not normalized:
        return {}

    status_by_username = {username: False for username in normalized}

    try:
        client = _presence_client()
        pipe = client.pipeline()
        for username in normalized:
            pipe.sismember(PRESENCE_ONLINE_USERS_KEY, username)
        memberships = pipe.execute()
    except Exception as exc:
        logger.warning("presence_batch_failed class=%s", type(exc).__name__)
        return {
            username: is_user_online(username)
            for username in normalized
        }

    for username, is_member in zip(normalized, memberships):
        if not is_member:
            continue
        status_by_username[username] = _cleanup_user_connection_tokens(username) > 0

    return status_by_username


def get_online_usernames():
    try:
        client = _presence_client()
        usernames = set()
        raw_usernames = list(client.smembers(PRESENCE_ONLINE_USERS_KEY) or set())
        for raw_username in raw_usernames:
            username = _decode_redis_value(raw_username).strip()
            if not username:
                continue
            if _cleanup_user_connection_tokens(username) > 0:
                usernames.add(username)

        return sorted(usernames)
    except Exception as exc:
        logger.warning("presence_lookup_failed class=%s", type(exc).__name__)
        return []


def get_group_online_users_payload(group_id):
    try:
        normalized_group_id = int(group_id)
    except (TypeError, ValueError):
        return None

    if normalized_group_id <= 0:
        return None

    try:
        from app.repositories import group_repository

        group = group_repository.get_group_by_id(normalized_group_id)
        members = group_repository.get_group_members(normalized_group_id)
        is_public_room = bool(group.is_public_room) if group is not None else False
        usernames = [
            (member.get("username") or "").strip()
            for member in members
            if isinstance(member, dict)
        ]
        online_status_by_username = get_users_online_status(usernames)
        online_users = []
        for member in members:
            if not isinstance(member, dict):
                continue
            username = (member.get("username") or "").strip()
            if not username:
                continue
            if is_public_room:
                if not _authorized_group_sids(username, normalized_group_id):
                    continue
            elif not online_status_by_username.get(username, False):
                continue

            online_users.append(
                {
                    "user_id": str(member.get("id") or ""),
                    "username": username,
                    "badge": member.get("badge"),
                    "profile_image_url": _build_profile_image_url(
                        member.get("image_object_name")
                    ),
                    "profile_image_shape": member.get("profile_image_shape", "circle"),
                }
            )

        return {
            "group_id": normalized_group_id,
            "online_users": online_users,
        }
    except Exception as exc:
        logger.warning("group_presence_failed class=%s", type(exc).__name__)
        return None


def _broadcast_presence(username, online, skip_sid=None):
    from app.db import db
    from app.models.group_model import GroupMember
    from app.models.profile_model import Profile
    from app.models.user_model import User

    # Called only at the end of connect, heartbeat and disconnect handlers.
    db.session.remove()
    if not _presence_broadcast_slots.acquire(blocking=False):
        return
    try:
        socketio.emit("user_status", {"username": username, "online": online},
                      skip_sid=skip_sid)
        try:
            rows = (
                db.session.query(GroupMember.group_id, User.id, User.badge,
                                 Profile.image_object_name, Profile.profile_image_shape)
                .join(User, User.id == GroupMember.user_id)
                .outerjoin(Profile, Profile.user_id == User.id)
                .filter(User.username == username).all()
            )
        finally:
            db.session.remove()
        for group_id, user_id, badge, image, shape in rows:
            socketio.emit(
                "group_presence_changed",
                {"group_id": group_id, "online": online, "user": {
                    "user_id": str(user_id), "username": username, "badge": badge,
                    "profile_image_url": _build_profile_image_url(image),
                    "profile_image_shape": shape or "circle",
                }},
                room=f"group_{group_id}",
            )
    except Exception:
        logger.warning("Presence broadcast unavailable")
    finally:
        _presence_broadcast_slots.release()


def _build_group_user_payload(username):
    normalized_username = _normalize_username(username)
    if not normalized_username:
        return None

    try:
        from app.repositories import profile_repository, user_repository

        user = user_repository.get_by_username(normalized_username)
        if not user:
            return None
        profile = profile_repository.get_by_user_id(user.id)
        return {
            "user_id": str(user.id),
            "username": normalized_username,
            "badge": user.badge,
            "profile_image_url": _build_profile_image_url(
                profile.image_object_name if profile else None
            ),
            "profile_image_shape": (
                profile.profile_image_shape if profile and profile.profile_image_shape else "circle"
            ),
        }
    except Exception as exc:
        logger.warning("member_presence_failed class=%s", type(exc).__name__)
        return {
            "user_id": "",
            "username": normalized_username,
            "badge": None,
            "profile_image_url": None,
            "profile_image_shape": "circle",
        }


def _normalize_utc(timestamp):
    if not isinstance(timestamp, datetime):
        return None
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=timezone.utc)
    return timestamp.astimezone(timezone.utc)


def _resolve_client_message_id(raw_value, *, required=False):
    if raw_value is None:
        if required:
            return None, "client_message_id is required"
        return None, None
    if not isinstance(raw_value, str):
        return None, "client_message_id must be a string"
    normalized = raw_value.strip()
    if not normalized:
        return None, "client_message_id cannot be blank"
    if len(normalized) > 128:
        return None, "client_message_id is too long"
    return normalized, None


def _build_contacts_update_payload(
    *,
    contact,
    from_username,
    to_username,
    timestamp,
    message_type,
    has_unread,
    unread_count=0,
    sync_reason="message",
):
    payload = {
        "contact": contact,
        "from": from_username,
        "to": to_username,
        "timestamp": timestamp,
        "type": message_type,
        "has_unread": bool(has_unread),
        "unread_count": max(0, int(unread_count or 0)),
        "sync_reason": sync_reason,
    }
    return payload


def _normalize_reaction_emoji(raw_emoji):
    if raw_emoji is None:
        return None
    if not isinstance(raw_emoji, str):
        return None
    normalized = raw_emoji.strip()
    if not normalized:
        return None
    if len(normalized) > 32:
        return None
    return normalized


def _touch_recently_online(username, seen_at=None):
    normalized_username = _normalize_username(username)
    if not normalized_username:
        return

    resolved_seen_at = _normalize_utc(seen_at) or datetime.now(timezone.utc)
    score = resolved_seen_at.timestamp()
    try:
        _presence_client().zadd(PRESENCE_RECENTLY_ONLINE_KEY, {normalized_username: score})
    except Exception as exc:
        logger.warning("recent_presence_failed class=%s", type(exc).__name__)


def get_recently_online_usernames(window_hours=24):
    try:
        resolved_window_hours = max(1, int(window_hours))
    except (TypeError, ValueError):
        resolved_window_hours = 24

    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=resolved_window_hours)

    # Keep users with active sockets in the rolling window even during long sessions.
    online_usernames = get_online_usernames()
    cutoff_ts = cutoff.timestamp()
    try:
        client = _presence_client()
        if online_usernames:
            client.zadd(PRESENCE_RECENTLY_ONLINE_KEY, dict.fromkeys(online_usernames, now.timestamp()))
        # Remove by score at execution time so concurrent heartbeats survive.
        client.zremrangebyscore(PRESENCE_RECENTLY_ONLINE_KEY, "-inf", math.nextafter(cutoff_ts, -math.inf))
        active_usernames = []
        for member, score in client.zrevrange(
            PRESENCE_RECENTLY_ONLINE_KEY, 0, -1, withscores=True
        ):
            member_name = _decode_redis_value(member).strip()
            if not member_name:
                continue
            if float(score) < cutoff_ts:
                continue
            active_usernames.append(member_name)
        return sorted(set(active_usernames))
    except Exception as exc:
        logger.warning("recent_presence_lookup_failed class=%s", type(exc).__name__)
        return sorted(online_usernames)


def _snapshot_local_connections():
    with _presence_state_lock:
        return [
            (username, list(sids))
            for username, sids in _user_sids.items()
            if username and sids
        ]


def _refresh_local_presence_connections():
    client = _presence_client()
    snapshot = _snapshot_local_connections()
    for start in range(0, len(snapshot), _presence_cleanup_batch_size):
        batch = snapshot[start:start + _presence_cleanup_batch_size]
        now = datetime.now(timezone.utc).timestamp()
        with client.pipeline(transaction=True) as pipe:
            for username, sids in batch:
                for sid in sids:
                    token = _presence_connection_token(sid)
                    pipe.sadd(_presence_connections_key(username), token)
                    pipe.setex(_presence_connection_token_key(token),
                               _presence_connection_ttl_seconds, username)
            pipe.sadd(PRESENCE_ONLINE_USERS_KEY, *(name for name, _ in batch))
            pipe.zadd(PRESENCE_RECENTLY_ONLINE_KEY, {name: now for name, _ in batch})
            pipe.execute()
        # A disconnect can finish between snapshot and EXEC.
        with _presence_state_lock:
            gone = [(name, sid) for name, sids in batch for sid in sids
                    if sid not in _user_sids.get(name, ())]
        for name, sid in gone:
            _set_user_offline(name, sid)


_presence_scan_cursor = 0


def _cleanup_online_presence_sample():
    global _presence_scan_cursor
    try:
        client = _presence_client()
        if hasattr(client, "sscan"):
            _presence_scan_cursor, raw_usernames = client.sscan(
                PRESENCE_ONLINE_USERS_KEY, cursor=_presence_scan_cursor, count=_presence_cleanup_batch_size)
        else:
            raw_usernames = list(client.smembers(PRESENCE_ONLINE_USERS_KEY) or ())[:_presence_cleanup_batch_size]
    except Exception as exc:
        logger.warning("presence_load_failed class=%s", type(exc).__name__)
        return

    for raw_username in raw_usernames:
        username = _decode_redis_value(raw_username).strip()
        if username:
            # The cleanup transaction owns online-set removal. A second SREM
            # here could erase a concurrent reconnect or a temporary read failure.
            _cleanup_user_connection_tokens(username)


def _presence_maintenance_loop():
    while True:
        try:
            socketio.sleep(_presence_heartbeat_interval_seconds)
            _refresh_local_presence_connections()
            _cleanup_online_presence_sample()
        except Exception as exc:
            logger.warning("presence_maintenance_failed class=%s", type(exc).__name__)
            socketio.sleep(1)


def _start_presence_maintenance_loop():
    global _presence_maintenance_started
    if _presence_maintenance_started:
        return
    _presence_maintenance_started = True
    socketio.start_background_task(_presence_maintenance_loop)


def register_socket_events():
    global _registered
    global _presence_connection_ttl_seconds
    global _presence_heartbeat_interval_seconds
    global _presence_cleanup_batch_size
    if _registered:
        return

    _presence_connection_ttl_seconds = _resolve_positive_int(
        current_app.config.get("PRESENCE_CONNECTION_TTL_SECONDS", 75),
        default_value=75,
        minimum=15,
    )
    _presence_heartbeat_interval_seconds = _resolve_positive_int(
        current_app.config.get("PRESENCE_HEARTBEAT_INTERVAL_SECONDS", 20),
        default_value=20,
        minimum=5,
    )
    if _presence_heartbeat_interval_seconds >= _presence_connection_ttl_seconds:
        _presence_heartbeat_interval_seconds = max(5, _presence_connection_ttl_seconds // 2)
    _presence_cleanup_batch_size = _resolve_positive_int(
        current_app.config.get("PRESENCE_CLEANUP_BATCH_SIZE", 200),
        default_value=200,
        minimum=10,
    )

    def _private_pending_batch_size():
        value = current_app.config.get("SOCKET_PENDING_PRIVATE_BATCH_SIZE", 100)
        try:
            return max(1, int(value))
        except (TypeError, ValueError):
            return 100

    def _group_pending_batch_size():
        value = current_app.config.get("SOCKET_PENDING_GROUP_BATCH_SIZE", 100)
        try:
            return max(1, int(value))
        except (TypeError, ValueError):
            return 100

    def _emit_pending_messages_chunk(username):
        batch_size = _private_pending_batch_size()
        pending = message_service.peek_messages_batch(username, limit=batch_size)
        if not pending:
            return 0

        remaining_count = message_service.get_pending_count(username)
        if reject_retired_socket(username):
            return 0
        emit("pending_messages", {
            "messages": pending,
            "has_more": remaining_count > len(pending),
            "remaining_count": remaining_count,
        })
        transient_ids = [
            (message or {}).get("message_id")
            for message in pending
            if isinstance((message or {}).get("message_id"), str)
        ]
        if transient_ids:
            message_service.ack_transient_messages(username, transient_ids)
        logger.info("pending_messages count=%d remaining=%d", len(pending), remaining_count)
        return len(pending)

    def _emit_pending_group_messages_chunk(username, group_id, group_name=None):
        batch_size = _group_pending_batch_size()
        pending_group = message_service.peek_group_messages_for_user(
            username, group_id, limit=batch_size
        )
        if not pending_group:
            return 0

        remaining_count = message_service.get_group_pending_count(username, group_id)
        if reject_retired_socket(username):
            return 0
        emit("pending_group_messages", {
            "group_id": group_id,
            "group_name": group_name or "Group Chat",
            "messages": pending_group,
            "has_more": remaining_count > len(pending_group),
            "remaining_count": remaining_count,
        })
        transient_ids = [
            (message or {}).get("message_id")
            for message in pending_group
            if isinstance((message or {}).get("message_id"), str)
        ]
        if transient_ids:
            message_service.ack_group_transient_messages(
                username, group_id, transient_ids
            )
        logger.info("pending_group_messages count=%d remaining=%d", len(pending_group), remaining_count)
        return len(pending_group)

    def _sync_group_read_state(username, group_id):
        pending_payloads = message_service.peek_group_messages_for_user(
            username,
            group_id,
            limit=500,
        )
        pending_message_ids = list(
            dict.fromkeys(
                payload.get("message_id")
                for payload in pending_payloads
                if isinstance(payload, dict) and isinstance(payload.get("message_id"), str)
            )
        )
        if not pending_message_ids:
            return 0

        marked, seen_payloads = message_service.mark_group_messages_seen_with_payloads(
            username=username,
            group_id=group_id,
            message_ids=pending_message_ids,
        )
        if marked <= 0 or not seen_payloads:
            return marked

        delivered_by_sender = {}
        seen_by_sender = {}
        offline_events_by_sender = {}

        destinations = durable_messaging.sender_rooms([
            (item.get("message_id"), item.get("from"), group_id) for item in seen_payloads])
        for payload in seen_payloads:
            sender = payload.get("from")
            message_id = payload.get("message_id")
            if not sender or message_id not in destinations or sender == username:
                continue

            seen_by_sender.setdefault(sender, []).append(message_id)
            if payload.get("delivered_now"):
                delivered_by_sender.setdefault(sender, []).append(message_id)

        for sender, message_ids in delivered_by_sender.items():
            delivered_payload = {
                "group_id": int(group_id),
                "message_ids": list(dict.fromkeys(message_ids)),
            }
            socketio.emit(
                "group_delivered_messages_status",
                delivered_payload,
                room=destinations[message_ids[0]],
            )
            if not is_user_online(sender):
                offline_events_by_sender.setdefault(destinations[message_ids[0]], []).append(
                    {
                        "event": "group_delivered_messages_status",
                        "payload": delivered_payload,
                    }
                )

        for sender, message_ids in seen_by_sender.items():
            seen_payload = {
                "group_id": int(group_id),
                "message_ids": list(dict.fromkeys(message_ids)),
            }
            socketio.emit(
                "group_seen_messages_status",
                seen_payload,
                room=destinations[message_ids[0]],
            )
            if not is_user_online(sender):
                offline_events_by_sender.setdefault(destinations[message_ids[0]], []).append(
                    {
                        "event": "group_seen_messages_status",
                        "payload": seen_payload,
                    }
                )

        for sender, events in offline_events_by_sender.items():
            message_service.queue_message_deletion_events_batch(sender, events)

        return marked

    def _emit_pending_delete_events(username):
        if reject_retired_socket(username):
            return
        pending_events = (message_service.pop_message_deletion_events(username)
                          if policy_service.may_read_legacy_events(username) else [])
        pending_events.extend(message_service.pop_message_deletion_events(session["messaging_room"]))
        for event in pending_events:
            if not isinstance(event, dict):
                continue
            event_name = event.get("event")
            payload = event.get("payload")
            if not event_name or not isinstance(payload, dict):
                continue
            emit(event_name, payload)

    @socketio.on("connect")
    def handle_connect(auth):
        username = request.environ.get(BROWSER_SOCKET_USERNAME)
        expected = request.environ.get(BROWSER_SOCKET_ACCOUNT)
        if username and not expected:
            return False
        if not username:
            token = _extract_access_token(auth)
            if not token:
                return False
            try:
                claims = decode_token(token)
                if claims.get("type") != "access" or policy_service.token_revoked(claims):
                    return False
                username = claims.get("sub")
                expected = claims.get("messaging_account")
            except Exception:
                return False

        from app.repositories import user_repository
        account = user_repository.get_by_username(username) if username else None
        if not account or account.is_suspended:
            return False

        if expected is not None and policy_service.messaging_account(account) != expected:
            return False
        session["username"] = username
        session["account_created_at"] = account.created_at.isoformat()
        session["messaging_account"] = policy_service.messaging_account(account)
        room = session["messaging_room"] = policy_service.messaging_room(account)
        user_id = account.id
        from app.db import db
        db.session.remove()
        # Gateways must also receive outstanding dispatches during a flag rollback.
        join_room(room)
        join_room(username)
        _register_user_sid(username, request.sid)
        became_online = _set_user_online(username, request.sid)

        _emit_pending_messages_chunk(username)
        _emit_pending_delete_events(username)

        try:
            from app.repositories import group_repository, message_repository

            groups = [(g.id, g.name, bool(g.is_public_room)) for g in group_repository.get_groups_for_user(user_id)]
            pending = message_repository.pending_group_ids(username)
            db.session.remove()
            for group_id, name, public in groups:
                if not public:
                    join_room(f"group_{group_id}")
                    _track_group_room_join(request.sid, group_id)
                if pending is None or group_id in pending:
                    _emit_pending_group_messages_chunk(username=username, group_id=group_id, group_name=name)
        except Exception as exc:
            logger.warning("pending_groups_failed class=%s", type(exc).__name__)

        try:
            unread_count = activity_notification_service.get_unread_count(username)
            if unread_count > 0:
                data = activity_notification_service.get_activity_notifications(
                    username, page=1, limit=10, unread_only=True
                )
                emit("pending_activity_notifications", {
                    "unread_count": unread_count,
                    "notifications": data.get("notifications", []),
                })
                logger.info("pending_activity_notifications count=%d", unread_count)
        except Exception as exc:
            logger.warning("pending_activity_failed class=%s", type(exc).__name__)

        emit(
            "connected",
            {
                "username": username,
                "messaging_version": 2 if durable_messaging.enabled() else 1,
                "story_reply_v2": durable_messaging.enabled(),
                "bound_private_v1": durable_messaging.enabled(),
                "sync_v2": current_app.config.get("MESSAGING_SYNC_V2", False),
                "presence": {
                    "heartbeat_interval_seconds": _presence_heartbeat_interval_seconds,
                    "timeout_seconds": _presence_connection_ttl_seconds,
                },
            },
        )
        if became_online:
            _broadcast_presence(username, True, skip_sid=request.sid)

    @socketio.on("disconnect")
    def handle_disconnect():
        username = session.get("username")
        _unregister_user_sid(username, request.sid)
        with _presence_state_lock:
            _sid_group_rooms.pop(request.sid, None)
            _typing_windows.pop(request.sid, None)
        if username:
            became_offline = _set_user_offline(username, request.sid)
            if became_offline:
                _broadcast_presence(username, False)

    @socketio.on("presence_heartbeat")
    def handle_presence_heartbeat(_data=None):
        username = session.get("username")
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        was_online = is_user_online(username)
        _refresh_presence_connection(username, request.sid)
        is_online_now = is_user_online(username)

        emit(
            "presence_heartbeat_ack",
            {
                "username": username,
                "online": is_online_now,
                "server_time": datetime.now(timezone.utc).isoformat(),
                "timeout_seconds": _presence_connection_ttl_seconds,
            },
        )
        if (not was_online) and is_online_now:
            _broadcast_presence(username, True, skip_sid=request.sid)

    @socketio.on("get_user_status")
    def handle_get_user_status(data):
        if not isinstance(data, dict) or not data.get("username"):
            emit("message_error", {"error": "Invalid payload"})
            return

        target_username = data.get("username")
        emit(
            "user_status",
            {"username": target_username, "online": is_user_online(target_username)},
        )

    @socketio.on("react_to_message")
    def handle_react_to_message(data):
        username = session.get("username")
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if reject_unavailable_sender(username):
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        message_id = data.get("message_id")
        if not isinstance(message_id, str) or not message_id.strip():
            emit("message_error", {"error": "message_id is required"})
            return
        message_id = message_id.strip()
        emoji = _normalize_reaction_emoji(data.get("emoji"))

        context = message_service.get_message_scope_context(message_id)
        if not isinstance(context, dict):
            emit("message_error", {"error": "Message not found"})
            return

        scope = context.get("scope")
        try:
            if scope in ("private", "group"):
                routes = durable_messaging.reaction_rooms(message_id, context)
                if routes.get(username) != session.get("messaging_room"):
                    emit("message_error", {"error": "Message unavailable"})
                    return
            if scope == "private":
                sender = context.get("sender")
                recipient = context.get("recipient")
                if username != sender and username != recipient:
                    emit("message_error", {"error": "You are not allowed to react to this message"})
                    return
                counterpart = recipient if username == sender else sender
                if emoji is None:
                    message_service.remove_message_reaction(message_id, username)
                else:
                    message_service.set_message_reaction(
                        message_id=message_id,
                        username=username,
                        emoji=emoji,
                        message_scope="private",
                        chat_counterpart=counterpart,
                    )
                reactions = message_service.get_message_reactions(message_id)
                sender_payload = {
                    "scope": "private",
                    "message_id": message_id,
                    "chat_id": recipient,
                    "reactions": reactions,
                    "updated_by": username,
                }
                recipient_payload = {
                    "scope": "private",
                    "message_id": message_id,
                    "chat_id": sender,
                    "reactions": reactions,
                    "updated_by": username,
                }
                for target, room in durable_messaging.reaction_rooms(message_id, context).items():
                    socketio.emit("message_reaction_updated",
                                  sender_payload if target == sender else recipient_payload, room=room)
                emit(
                    "message_reaction_applied",
                    sender_payload if username == sender else recipient_payload,
                )
                return

            if scope == "group":
                group_id = context.get("group_id")
                try:
                    group_id = int(group_id)
                except (TypeError, ValueError):
                    emit("message_error", {"error": "Invalid group message context"})
                    return

                from app.repositories import group_repository, user_repository

                user = user_repository.get_by_username(username)
                if not user or not group_repository.is_member(group_id, user.id):
                    emit("message_error", {"error": "You are not a member of this group"})
                    return

                if emoji is None:
                    message_service.remove_message_reaction(message_id, username)
                else:
                    message_service.set_message_reaction(
                        message_id=message_id,
                        username=username,
                        emoji=emoji,
                        message_scope="group",
                        group_id=group_id,
                    )
                reactions = message_service.get_message_reactions(message_id)
                payload = {
                    "scope": "group",
                    "group_id": group_id,
                    "message_id": message_id,
                    "reactions": reactions,
                    "updated_by": username,
                }
                for room in durable_messaging.group_rooms(message_id, group_id, active=True, lock=True).values():
                    socketio.emit("message_reaction_updated", payload, room=room)
                emit("message_reaction_applied", payload)
                return

            emit("message_error", {"error": "Unsupported message scope"})
        except ValueError as exc:
            emit("message_error", {"error": str(exc)})
        except Exception as exc:
            logger.error("reaction_failed class=%s", type(exc).__name__)
            emit("message_error", {"error": "Failed to apply reaction"})

    def reject_retired_socket(sender):
        from app.repositories import user_repository
        account = user_repository.get_by_username(sender, refresh=True)
        if not account or account.is_suspended or policy_service.messaging_account(account) != session.get("messaging_account"):
            emit("message_error", {"error": "Account unavailable", "code": "account_unavailable"})
            return True
        return False

    def reject_unavailable_sender(sender):
        if reject_retired_socket(sender):
            return True
        if policy_service.terms_required(sender):
            emit("message_error", policy_service.TERMS_REQUIRED)
            return True
        return False

    def retryable_database_errors(handler):
        @wraps(handler)
        def guarded(data):
            try:
                return handler(data)
            except (PoolTimeout, OperationalError) as error:
                from app.db import db
                db.session.remove()
                logger.warning("submission_database_unavailable class=%s", type(error).__name__)
                payload = {"error": "Retry with the same message ID", "code": "database_unavailable"}
                if isinstance(data, dict):
                    cid, _ = _resolve_client_message_id(data.get("client_message_id"))
                    if cid:
                        payload["client_message_id"] = cid
                    key = "group_id" if request.event["message"] == "send_group_message" else "to"
                    if isinstance(data.get(key), (int, str)):
                        payload[key] = data[key]
                emit("message_error", payload)
        return guarded

    @socketio.on("send_bound_message")
    @socketio.on("send_message")
    @retryable_database_errors
    def handle_send_message(data):
        sender = session.get("username")
        if not sender:
            emit("message_error", {"error": "Unauthorized"})
            return

        if reject_unavailable_sender(sender):
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        recipient = data.get("to")
        encrypted_message = data.get("message")
        encrypted_key = data.get("encrypted_key")
        attachment = data.get("attachment")
        message_type = data.get("type")
        reply_to_message_id = data.get("reply_to_message_id")
        reply_to_sender = data.get("reply_to_sender")
        encrypted_reply_preview = data.get("encrypted_reply_preview")
        encrypted_reply_key = data.get("encrypted_reply_key")
        sender_encrypted_message = data.get("sender_encrypted_message")
        sender_encrypted_key = data.get("sender_encrypted_key")
        client_message_id, correlation_error = _resolve_client_message_id(
            data.get("client_message_id"),
            required=True,
        )
        if correlation_error:
            emit(
                "message_error",
                {
                    "error": correlation_error,
                    "code": "invalid_client_message_id",
                },
            )
            return

        def reject_private(error, code):
            error_payload = {
                "error": error, "code": code, "client_message_id": client_message_id,
                "to": recipient if isinstance(recipient, str) else None,
            }
            wire_id = data.get("wire_id")
            if code == "stale_recipient_key" and isinstance(wire_id, str) and 0 < len(wire_id) <= 64:
                error_payload["wire_id"] = wire_id
            emit("message_error", error_payload)

        if not isinstance(recipient, str) or not recipient.strip() or (
            message_type is not None and not isinstance(message_type, str)
        ):
            reject_private("Invalid recipient or type", "invalid_content")
            return

        if attachment is not None and not isinstance(attachment, dict):
            reject_private("Invalid attachment payload", "invalid_attachment_payload")
            return

        bound = (request.event["message"] == "send_bound_message" or
                 "recipient_binding" in data or "reconcile_only" in data)
        if bound and (not durable_messaging.enabled() or "reconcile_only" in data or
                      not data.get("recipient_binding")):
            # Even a complete wire retry may have lost its ACK just before
            # rollback. Never route it through the unbound legacy write path.
            existing = durable_messaging.confirm_private(sender, recipient, client_message_id,
                                                          session.get("account_created_at"))
            if existing:
                emit("message_sent", dict(to=recipient, client_message_id=client_message_id,
                     message_id=existing["message_id"], timestamp=existing["timestamp"], type=existing["type"]))
            elif not durable_messaging.enabled() and data.get("recipient_binding") and "reconcile_only" not in data:
                # A rollback cannot adjudicate a bound send. Leave it retryable
                # with its original operation and audience until service returns.
                reject_private("Bound messaging temporarily unavailable", "bound_messaging_unavailable")
            else:
                reject_private("Verify the original recipient", "recipient_unverified")
            return

        if not durable_messaging.enabled() and "sender_public_key" in data:
            from app.repositories import user_repository

            account = user_repository.get_by_username_for_key_check(sender)
            if not account or not account.public_key or data["sender_public_key"] != account.public_key:
                reject_private("Encrypted messaging moved to another phone", "stale_sender_key")
                return

        try:
            payload, created = message_service.send_message_with_status(
                sender,
                recipient,
                encrypted_message,
                encrypted_key,
                attachment=attachment,
                message_type=message_type,
                reply_to_message_id=reply_to_message_id,
                reply_to_sender=reply_to_sender,
                encrypted_reply_preview=encrypted_reply_preview,
                encrypted_reply_key=encrypted_reply_key,
                sender_encrypted_message=sender_encrypted_message,
                sender_encrypted_key=sender_encrypted_key,
                client_message_id=client_message_id,
                sender_incarnation=session.get("account_created_at"),
                sender_key=(data.get("sender_public_key") or "") if (
                    bound or "sender_public_key" in data or "recipient_public_key" in data) else None,
                recipient_binding=data.get("recipient_binding") if bound else None,
                recipient_key=(data.get("recipient_public_key") or "") if bound or "recipient_public_key" in data else None,
            )
        except durable_messaging.StaleSenderKey:
            reject_private("Encrypted messaging moved to another phone", "stale_sender_key")
            return
        except durable_messaging.RecipientChanged:
            reject_private("Recipient account changed", "recipient_changed")
            return
        except durable_messaging.StaleRecipientKey:
            reject_private("Refresh recipient key", "stale_recipient_key")
            return
        except ValueError as exc:
            reject_private(str(exc), "invalid_content")
            return
        except PermissionError as exc:
            reject_private(str(exc), "blocked")
            return

        recipient_room = None
        if created and not durable_messaging.enabled():
            recipient_room = durable_messaging.legacy_rooms([recipient], payload).get(recipient)
        if recipient_room:
            recipient_payload = dict(payload)
            recipient_payload.pop("sender_encrypted_message", None)
            recipient_payload.pop("sender_encrypted_key", None)
            socketio.emit("new_message", recipient_payload, room=recipient_room)
            push_notification_service.enqueue_notification(recipient, "private", payload["message_id"], sender=sender)
            if is_user_online(recipient):
                message_service.ack_transient_messages(
                    recipient,
                    [payload["message_id"]],
                )

            recipient_unread = notification_service.get_sender_unread_summary(
                recipient,
                sender,
            )
            sender_unread = notification_service.get_sender_unread_summary(
                sender,
                recipient,
            )

            recipient_contacts_update = _build_contacts_update_payload(
                contact=sender,
                from_username=sender,
                to_username=recipient,
                timestamp=payload["timestamp"],
                message_type=payload["type"],
                has_unread=recipient_unread.get("count", 0) > 0,
                unread_count=recipient_unread.get("count", 0),
                sync_reason="incoming_message",
            )
            sender_contacts_update = _build_contacts_update_payload(
                contact=recipient,
                from_username=sender,
                to_username=recipient,
                timestamp=payload["timestamp"],
                message_type=payload["type"],
                has_unread=sender_unread.get("count", 0) > 0,
                unread_count=sender_unread.get("count", 0),
                sync_reason="outgoing_message",
            )

            socketio.emit("contacts_updated", recipient_contacts_update, room=recipient_room)
            emit("contacts_updated", sender_contacts_update)

        emit(
            "message_sent",
            {
                "to": recipient,
                "message_id": payload["message_id"],
                "client_message_id": payload.get("client_message_id"),
                "timestamp": payload["timestamp"],
                "type": payload["type"],
            },
        )

    def _private_scope_ignored_payload(scope_result):
        ignored = []
        unknown_ids = scope_result.get("unknown_ids") or []
        wrong_chat_ids = scope_result.get("wrong_chat_ids") or []

        if unknown_ids:
            ignored.append(
                {
                    "reason": "unknown_message_ids",
                    "count": len(unknown_ids),
                    "message_ids": unknown_ids,
                }
            )
        if wrong_chat_ids:
            ignored.append(
                {
                    "reason": "wrong_chat_scope",
                    "count": len(wrong_chat_ids),
                    "message_ids": wrong_chat_ids,
                }
            )
        return ignored

    @socketio.on("sync_v2")
    def sync_v2(data):
        from app.db import db
        from app.services.message_sync import page, SyncAccountUnavailable
        username = session.get("username")
        owner = session.get("messaging_account")
        if not username or not owner or not current_app.config.get("MESSAGING_SYNC_V2") or not isinstance(data, dict):
            return
        cursor = data.get("cursor")
        if cursor is not None and (not isinstance(cursor, str) or len(cursor) > 1024):
            emit("sync_error_v2", {"code": "invalid_cursor", "username": username})
            return
        # Reject overlapping reads before SQL preflight. The set contains only
        # in-flight owners, so disconnects cannot leak per-account state.
        limit = _resolve_positive_int(current_app.config.get("MESSAGING_SYNC_CONCURRENCY"), 4, 1)
        with _sync_lock:
            admitted = owner not in _sync_active and len(_sync_active) < limit
            if admitted:
                _sync_active.add(owner)
        if not admitted:
            emit("sync_error_v2", dict(code="busy", username=username))
            return
        try:
            if reject_unavailable_sender(username):
                return
            result = page(username, cursor, 50, expected_account=owner)
        except SyncAccountUnavailable:
            emit("message_error", dict(code="account_unavailable", error="Account unavailable"))
            return
        except ValueError:
            db.session.rollback()
            emit("sync_error_v2", dict(code="invalid_cursor", previous=cursor, username=username))
            return
        except (PoolTimeout, OperationalError):
            db.session.remove()
            emit("sync_error_v2", dict(code="busy", username=username))
            return
        finally:
            with _sync_lock:
                _sync_active.discard(owner)
        emit("changes_v2", dict(result, previous=cursor, username=username))

    @socketio.on("receipts_v2")
    def receive_receipts(data):
        username = session.get("username")
        if not username or not durable_messaging.enabled() or not isinstance(data, dict):
            return
        ids = data.get("message_ids")
        read = data.get("read")
        if (not isinstance(ids, list) or not 1 <= len(ids) <= 100 or not isinstance(read, bool)
                or not all(isinstance(mid, str) and 0 < len(mid) <= 64 for mid in ids)):
            emit("message_error", {"code": "invalid_receipts"})
            return
        # Only threaded gateways can wait without blocking a cooperative runtime.
        timeout = 3 if socketio.server.async_mode == "threading" else 0
        if not _receipt_slots.acquire(timeout=timeout):
            emit("message_error", {"code": "receipts_busy"})
            return
        try:
            changes = durable_messaging.receipts(
                username, ids, read, expected_account=session.get("messaging_account") or "", require_terms=True)
            if changes is None:
                emit("message_error", {"error": "Account unavailable", "code": "account_unavailable"})
                return
            routes = durable_messaging.sender_rooms(changes)
        except durable_messaging.ReceiptTermsRequired:
            emit("message_error", policy_service.TERMS_REQUIRED)
            return
        except (OperationalError, PoolTimeout):
            from app.db import db
            db.session.rollback()
            emit("message_error", {"code": "database_unavailable"})
            return
        finally:
            _receipt_slots.release()
        emit("receipts_confirmed_v2", {"read": read, "message_ids": ids, "username": username})
        batches = {}
        for mid, sender, group in changes:
            if mid in routes:
                batches.setdefault((routes[mid], group), []).append(mid)
        for (sender, group), mids in batches.items():
            body = {"group_id": group} if group else {"chat_id": username}
            body["message_ids"] = mids
            prefix = "group_" if group else ""
            status = "seen" if read else "delivered"
            socketio.emit(f"{prefix}{status}_messages_status", body, room=sender)
        # A cursor client drains its own pages. Replaying a whole pending page per
        # partial receipt batch can multiply traffic on a large reconnect.
        if current_app.config.get("MESSAGING_SYNC_V2") and data.get("sync_v2") is True:
            return
        if any(group is None for _, _, group in changes):
            _emit_pending_messages_chunk(username)
        for group in {gid for _, _, gid in changes if gid}:
            _emit_pending_group_messages_chunk(username, group)

    def scoped_legacy_receipts(username, ids, read, *, chat_id=None, group_id=None, ignored=None):
        """Keep old acknowledgement shapes while sharing the v2 authorization transaction."""
        total = 0
        ids = list(dict.fromkeys(ids))
        for start in range(0, len(ids), 100):
            delivered_now = set()
            changes = durable_messaging.receipts(
                username, ids[start:start + 100], read, expected_account=session["messaging_account"],
                private_sender=chat_id, group_id=group_id, delivered_now=delivered_now)
            if changes is None:
                emit("message_error", {"error": "Account unavailable", "code": "account_unavailable"})
                return
            total += len(changes)
            routes = durable_messaging.sender_rooms(changes)
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            offline = {}
            for mid, sender, gid in changes:
                if mid not in routes or sender == username:
                    continue
                room = routes[mid]
                fields = dict(group_id=gid) if gid is not None else dict(chat_id=username)
                events = []
                prefix = "group_" if gid is not None else ""
                if not read or mid in delivered_now:
                    events.append((prefix + "message_delivered", dict(fields, message_id=mid,
                                   delivered_to=username, delivered_at=now)))
                if read:
                    events.append((prefix + "message_seen", dict(fields, message_id=mid, seen_by=username, seen_at=now)))
                for event, body in events:
                    socketio.emit(event, body, room=room)
                    if gid is None:
                        offline.setdefault(room, []).append(dict(event=event, payload=body))
            if offline and not is_user_online(chat_id):
                for room, events in offline.items():
                    message_service.queue_message_deletion_events_batch(room, events)
        result = dict(group_id=group_id) if group_id is not None else dict(chat_id=chat_id, ignored=ignored)
        result["marked" if read else "removed"] = total
        emit(("group_" if group_id is not None else "") + ("read_confirmed" if read else "ack_confirmed"), result)
        if not read:
            if group_id is None:
                _emit_pending_messages_chunk(username)
            else:
                from app.repositories import group_repository
                group = group_repository.get_group_by_id(group_id)
                _emit_pending_group_messages_chunk(username, group_id, group.name if group else None)

    @socketio.on("ack_messages")
    def handle_ack_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        chat_id = (data.get("chat_id") or "").strip()
        message_ids = data.get("message_ids")
        if not chat_id or not isinstance(message_ids, list) or not message_ids:
            emit("message_error", {"error": "chat_id and message_ids are required"})
            return

        normalized_message_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        if not normalized_message_ids:
            emit("message_error", {"error": "message_ids must contain valid ids"})
            return

        scope_result = message_service.classify_private_message_ids_for_chat(
            recipient=username,
            sender=chat_id,
            message_ids=normalized_message_ids,
        )
        if not scope_result.get("db_verified", False):
            emit(
                "message_error",
                {
                    "error": "Durable message store unavailable for ack validation",
                    "code": "ack_requires_durable_store",
                },
            )
            return

        ack_message_ids = scope_result.get("scoped_ids") or []
        ignored = _private_scope_ignored_payload(scope_result)
        if not ack_message_ids:
            emit(
                "ack_confirmed",
                {
                    "chat_id": chat_id,
                    "removed": 0,
                    "ignored": ignored,
                },
            )
            _emit_pending_messages_chunk(username)
            return

        if durable_messaging.enabled():
            return scoped_legacy_receipts(username, ack_message_ids, False, chat_id=chat_id, ignored=ignored)
        removed, removed_payloads = message_service.ack_messages_with_payloads(
            username, ack_message_ids
        )
        delivered_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        delivered_ids_by_sender = {}
        for payload in removed_payloads:
            sender = payload.get("from")
            message_id = payload.get("message_id")
            if not sender or not message_id or sender == username:
                continue
            delivered_ids_by_sender.setdefault(sender, []).append(message_id)

        destinations = durable_messaging.sender_rooms([
            (mid, sender, None) for sender, ids in delivered_ids_by_sender.items() for mid in ids])
        for sender, sender_message_ids in delivered_ids_by_sender.items():
            message_service.mark_private_messages_delivered_batch(
                sender, username, sender_message_ids
            )
            offline_events = []
            sender_online = is_user_online(sender)
            for message_id in sender_message_ids:
                room = destinations.get(message_id)
                if not room:
                    continue
                delivered_payload = {
                    "chat_id": username,
                    "message_id": message_id,
                    "delivered_to": username,
                    "delivered_at": delivered_at,
                }
                socketio.emit(
                    "message_delivered",
                    delivered_payload,
                    room=room,
                )
                if not sender_online:
                    offline_events.append(
                        {
                            "event": "message_delivered",
                            "payload": delivered_payload,
                        }
                    )

            if offline_events:
                message_service.queue_message_deletion_events_batch(
                    destinations[offline_events[0]["payload"]["message_id"]],
                    offline_events,
                )

        emit(
            "ack_confirmed",
            {
                "chat_id": chat_id,
                "removed": removed,
                "ignored": ignored,
            },
        )
        _emit_pending_messages_chunk(username)

        if chat_id:
            unread_snapshot = notification_service.get_sender_unread_summary(
                username,
                chat_id,
            )
            unread_count = unread_snapshot.get("count", 0)
            emit(
                "contacts_updated",
                _build_contacts_update_payload(
                    contact=chat_id,
                    from_username=chat_id,
                    to_username=username,
                    timestamp=unread_snapshot.get("last_timestamp", ""),
                    message_type=unread_snapshot.get("last_type", "text"),
                    has_unread=unread_count > 0,
                    unread_count=unread_count,
                    sync_reason="ack",
                ),
            )

    @socketio.on("mark_read_messages")
    def handle_mark_read_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        chat_id = (data.get("chat_id") or "").strip()
        message_ids = data.get("message_ids")
        if not chat_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "chat_id and message_ids are required"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        if not normalized_ids:
            emit("message_error", {"error": "message_ids must contain valid ids"})
            return

        scope_result = message_service.classify_private_message_ids_for_chat(
            recipient=username,
            sender=chat_id,
            message_ids=normalized_ids,
        )
        if not scope_result.get("db_verified", False):
            emit(
                "message_error",
                {
                    "error": "Durable message store unavailable for read validation",
                    "code": "read_requires_durable_store",
                },
            )
            return

        readable_ids = scope_result.get("scoped_ids") or []
        ignored = _private_scope_ignored_payload(scope_result)
        if not readable_ids:
            emit(
                "read_confirmed",
                {
                    "chat_id": chat_id,
                    "marked": 0,
                    "ignored": ignored,
                },
            )
            return

        if durable_messaging.enabled():
            return scoped_legacy_receipts(username, readable_ids, True, chat_id=chat_id, ignored=ignored)
        message_service.mark_private_messages_seen_batch(chat_id, username, readable_ids)
        seen_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        sender_online = is_user_online(chat_id)
        offline_events = []

        destinations = durable_messaging.sender_rooms([(mid, chat_id, None) for mid in readable_ids])
        for message_id in readable_ids:
            room = destinations.get(message_id)
            if not room:
                continue
            seen_payload = {
                "chat_id": username,
                "message_id": message_id,
                "seen_by": username,
                "seen_at": seen_at,
            }
            socketio.emit(
                "message_seen",
                seen_payload,
                room=room,
            )
            if not sender_online:
                offline_events.append(
                    {
                        "event": "message_seen",
                        "payload": seen_payload,
                    }
                )

        if offline_events:
            message_service.queue_message_deletion_events_batch(
                destinations[offline_events[0]["payload"]["message_id"]],
                offline_events,
            )

        emit(
            "read_confirmed",
            {
                "chat_id": chat_id,
                "marked": len(readable_ids),
                "ignored": ignored,
            },
        )

    @socketio.on("sync_private_chat_read_state")
    def handle_sync_private_chat_read_state(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        chat_id = (data.get("chat_id") or "").strip()
        if not chat_id:
            emit("message_error", {"error": "chat_id is required"})
            return

        synced = {} if durable_messaging.enabled() else message_service.sync_private_chat_read_state(
            recipient=username,
            sender=chat_id,
        )
        synced_ids = synced.get("message_ids") or []
        destinations = durable_messaging.sender_rooms([(mid, chat_id, None) for mid in synced_ids])
        synced_ids = [mid for mid in synced_ids if mid in destinations]
        if synced_ids:
            room = destinations[synced_ids[0]]
            delivered_payload = {
                "chat_id": username,
                "message_ids": synced_ids,
            }
            seen_payload = {
                "chat_id": username,
                "message_ids": synced_ids,
            }
            socketio.emit(
                "delivered_messages_status",
                delivered_payload,
                room=room,
            )
            socketio.emit(
                "seen_messages_status",
                seen_payload,
                room=room,
            )
            if not is_user_online(chat_id):
                message_service.queue_message_deletion_events_batch(
                    room,
                    [
                        {
                            "event": "delivered_messages_status",
                            "payload": delivered_payload,
                        },
                        {
                            "event": "seen_messages_status",
                            "payload": seen_payload,
                        },
                    ],
                )

        unread_snapshot = notification_service.get_sender_unread_summary(
            username,
            chat_id,
        )
        unread_count = unread_snapshot.get("count", 0)
        emit(
            "contacts_updated",
            _build_contacts_update_payload(
                contact=chat_id,
                from_username=chat_id,
                to_username=username,
                timestamp=unread_snapshot.get("last_timestamp", ""),
                message_type=unread_snapshot.get("last_type", "text"),
                has_unread=unread_count > 0,
                unread_count=unread_count,
                sync_reason="chat_open_sync",
            ),
        )
        emit(
            "private_chat_state_synced",
            {
                "chat_id": chat_id,
                "marked_delivered": int(synced.get("marked_delivered", 0)),
                "marked_seen": int(synced.get("marked_seen", 0)),
            },
        )

    @socketio.on("get_delivered_messages")
    def handle_get_delivered_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        chat_id = (data.get("chat_id") or "").strip()
        message_ids = data.get("message_ids")
        if not chat_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "chat_id and message_ids are required"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        delivered_ids = message_service.get_private_delivered_message_ids(
            sender=username,
            recipient=chat_id,
            message_ids=normalized_ids,
        )
        emit(
            "delivered_messages_status",
            {
                "chat_id": chat_id,
                "message_ids": delivered_ids,
            },
        )

    @socketio.on("get_seen_messages")
    def handle_get_seen_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        chat_id = (data.get("chat_id") or "").strip()
        message_ids = data.get("message_ids")
        if not chat_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "chat_id and message_ids are required"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        seen_ids = message_service.get_private_seen_message_ids(
            sender=username,
            recipient=chat_id,
            message_ids=normalized_ids,
        )
        emit(
            "seen_messages_status",
            {
                "chat_id": chat_id,
                "message_ids": seen_ids,
            },
        )

    @socketio.on("join_group")
    def handle_join_group(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict) or not data.get("group_id"):
            emit("message_error", {"error": "group_id is required"})
            return

        group_id = data.get("group_id")

        try:
            from app.repositories import user_repository, group_repository
            user = user_repository.get_by_username(username)
            if not user or not group_repository.is_member(group_id, user.id):
                emit("message_error", {"error": "You are not a member of this group"})
                return
        except Exception as exc:
            logger.warning("join_membership_failed class=%s", type(exc).__name__)
            emit("message_error", {"error": "Failed to verify group membership"})
            return

        room_name = f"group_{group_id}"
        join_room(room_name)
        _track_group_room_join(request.sid, group_id)
        emit("group_joined", {"group_id": group_id})
        try:
            group = group_repository.get_group_by_id(group_id)
        except Exception:
            group = None
        _emit_pending_group_messages_chunk(
            username=username,
            group_id=group_id,
            group_name=group.name if group else "Group Chat",
        )
        online_payload = get_group_online_users_payload(group_id)
        if online_payload is not None:
            emit("group_online_users", online_payload)
        marked_as_read = 0 if durable_messaging.enabled() else _sync_group_read_state(username=username, group_id=group_id)
        emit(
            "group_read_state_synced",
            {
                "group_id": group_id,
                "marked": marked_as_read,
            },
        )
        logger.debug("User %s joined group room %s", username, room_name)

    @socketio.on("leave_group")
    def handle_leave_group(data):
        username = session.get("username")
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict) or not data.get("group_id"):
            emit("message_error", {"error": "group_id is required"})
            return

        group_id = data.get("group_id")
        try:
            normalized_group_id = int(group_id)
        except (TypeError, ValueError):
            emit("message_error", {"error": "group_id is required"})
            return

        room_name = f"group_{normalized_group_id}"
        try:
            socketio.server.leave_room(request.sid, room_name, namespace="/")
        except Exception as exc:
            logger.warning("leave_room_failed class=%s", type(exc).__name__)
        _track_group_room_leave(request.sid, normalized_group_id)
        emit("group_left", {"group_id": normalized_group_id})

    @socketio.on("get_group_online_users")
    def handle_get_group_online_users(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict) or not data.get("group_id"):
            emit("message_error", {"error": "group_id is required"})
            return

        group_id = data.get("group_id")
        try:
            from app.repositories import group_repository, user_repository

            user = user_repository.get_by_username(username)
            if not user or not group_repository.is_member(group_id, user.id):
                emit("message_error", {"error": "You are not a member of this group"})
                return
        except Exception as exc:
            logger.warning("online_membership_failed class=%s", type(exc).__name__)
            emit("message_error", {"error": "Failed to verify group membership"})
            return

        payload = get_group_online_users_payload(group_id)
        if payload is None:
            emit("message_error", {"error": "Failed to load group online users"})
            return
        emit("group_online_users", payload)

    @socketio.on("group_typing")
    def handle_group_typing(data):
        username = session.get("username")
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict) or not data.get("group_id"):
            emit("message_error", {"error": "group_id is required"})
            return

        raw_id = data.get("group_id")
        is_typing = data.get("is_typing", True)
        if (type(raw_id) not in (str, int) or not str(raw_id).isascii() or not str(raw_id).isdigit()
                or len(str(raw_id)) > 10 or not 0 < int(raw_id) <= 2147483647 or type(is_typing) is not bool):
            return
        group_id = int(raw_id)
        if durable_messaging.enabled() and not _allow_typing(request.sid, group_id, is_typing):
            return

        try:
            from app.repositories import group_repository, user_repository

            user = user_repository.get_by_username(username)
            if (not user or user.is_suspended or user.created_at.isoformat() != session.get("account_created_at")
                    or not group_repository.is_member(group_id, user.id)):
                emit("message_error", {"error": "You are not a member of this group"})
                return
        except Exception as exc:
            logger.warning("typing_membership_failed class=%s", type(exc).__name__)
            emit("message_error", {"error": "Failed to verify group membership"})
            return

        user_payload = _build_group_user_payload(username)
        if not user_payload:
            return

        socketio.emit(
            "group_typing",
            {
                "group_id": int(group_id),
                "is_typing": is_typing,
                "user": user_payload,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
            room=f"group_{group_id}",
            skip_sid=request.sid,
        )

    @socketio.on("send_group_message")
    @retryable_database_errors
    def handle_send_group_message(data):
        sender = session.get("username")
        if not sender:
            emit("message_error", {"error": "Unauthorized"})
            return

        if reject_unavailable_sender(sender):
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_text = data.get("message")
        attachment = data.get("attachment")
        message_type = data.get("type")
        reply_to_message_id = data.get("reply_to_message_id")
        reply_to_sender = data.get("reply_to_sender")
        encrypted_reply_preview = data.get("encrypted_reply_preview")
        encrypted_keys = data.get("encrypted_keys")
        recipient_key_records = data.get("recipient_key_records")
        group_key_ref = data.get("group_key_ref")
        client_message_id, correlation_error = _resolve_client_message_id(
            data.get("client_message_id"),
            required=True,
        )

        def emit_group_message_error(error, code):
            payload = {
                "group_id": group_id,
                "error": error,
                "code": code,
            }
            if client_message_id:
                payload["client_message_id"] = client_message_id
            emit("message_error", payload)

        if correlation_error:
            emit_group_message_error(correlation_error, "invalid_client_message_id")
            return

        if not group_id:
            emit_group_message_error("group_id is required", "missing_group_id")
            return

        if not message_text and not attachment:
            emit_group_message_error(
                "Message or attachment is required",
                "missing_message_or_attachment",
            )
            return

        if attachment is not None and not isinstance(attachment, dict):
            emit_group_message_error("Invalid attachment payload", "invalid_attachment_payload")
            return

        try:
            from app.repositories import user_repository, group_repository
            from app.repositories import message_repository
            from app.services import public_room_message_expiry_service

            user = user_repository.get_by_username(sender)
            try:
                normalized_group_id = int(group_id)
            except (TypeError, ValueError):
                emit_group_message_error("group_id is required", "missing_group_id")
                return
            group = group_repository.get_group_by_id(normalized_group_id)
            if group is None:
                emit_group_message_error("Group not found", "missing_group_id")
                return
            is_public_room = bool(group.is_public_room)

            if not durable_messaging.enabled() and not is_public_room and "sender_public_key" in data:
                active_sender = user_repository.get_by_username_for_key_check(sender)
                if not active_sender or not active_sender.public_key or data["sender_public_key"] != active_sender.public_key:
                    emit_group_message_error("Encrypted messaging moved to another phone", "stale_sender_key")
                    return

            if not user or not group_repository.is_member(normalized_group_id, user.id):
                emit_group_message_error(
                    "You are not a member of this group",
                    "not_group_member",
                )
                return
            membership_version = group_repository.get_membership_version(normalized_group_id)

            normalized_type = message_type
            if normalized_type:
                normalized_type = normalized_type.strip().lower()
                if normalized_type not in message_service.ALLOWED_MESSAGE_TYPES:
                    emit_group_message_error("Invalid message type", "invalid_message_type")
                    return
            elif attachment and message_text:
                normalized_type = "mixed"
            elif attachment:
                normalized_type = attachment.get("type", "image")
            else:
                normalized_type = "text"

            normalized_recipient_keys = message_repository.normalize_recipient_key_records(
                recipient_key_records
            )
            if not normalized_recipient_keys:
                normalized_recipient_keys = message_repository.normalize_encrypted_keys_map(
                    encrypted_keys
                )

            normalized_group_key_ref = message_repository.normalize_group_key_ref(
                group_key_ref
            )
            if (not is_public_room) and (not normalized_recipient_keys):
                if not normalized_group_key_ref:
                    emit_group_message_error(
                        "recipient_key_records or group_key_ref is required",
                        "missing_group_key_material",
                    )
                    return
                persisted_keys = message_repository.get_group_key_record_map(
                    group_id=group_id,
                    sender=sender,
                    group_key_ref=normalized_group_key_ref,
                )
                if not persisted_keys:
                    emit_group_message_error(
                        "Unknown group_key_ref for sender",
                        "unknown_group_key_ref",
                    )
                    return

            if client_message_id and not durable_messaging.enabled():
                existing_payload = message_service.get_group_message_by_client_message_id(
                    sender=sender,
                    group_id=normalized_group_id,
                    client_message_id=client_message_id,
                )
                if existing_payload is not None:
                    emit(
                        "group_message_sent",
                        {
                            "group_id": group_id,
                            "message_id": existing_payload["message_id"],
                            "client_message_id": existing_payload.get("client_message_id"),
                            "timestamp": existing_payload["timestamp"],
                            "type": existing_payload["type"],
                        },
                    )
                    return

            payload = message_repository.build_group_message_payload(
                sender=sender,
                group_id=normalized_group_id,
                encrypted_message=message_text,
                attachment=attachment,
                message_type=normalized_type,
                reply_to_message_id=reply_to_message_id,
                reply_to_sender=reply_to_sender,
                encrypted_reply_preview=encrypted_reply_preview,
                encrypted_keys=normalized_recipient_keys,
                recipient_key_records=recipient_key_records,
                group_key_ref=normalized_group_key_ref,
                client_message_id=client_message_id,
                expires_at=(
                    (datetime.now(timezone.utc) + timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    if is_public_room
                    else None
                ),
                encryption_mode=("none" if is_public_room else "e2ee"),
            )

            if durable_messaging.enabled():
                try:
                    canonical, created = durable_messaging.accept(
                        payload, membership_version=membership_version,
                        member_public_keys=data.get("member_public_keys"),
                        sender_key=(data.get("sender_public_key") or "") if "sender_public_key" in data else None,
                        sender_incarnation=session.get("account_created_at"),
                    )
                except durable_messaging.StaleSenderKey:
                    emit_group_message_error("Encrypted messaging moved to another phone", "stale_sender_key")
                    return
                except durable_messaging.IncompleteAudience:
                    emit_group_message_error("Refresh group encryption keys", "group_keys_changed")
                    return
                except PermissionError:
                    emit_group_message_error("Membership required", "not_group_member")
                    return
                emit("group_message_sent", {
                    "group_id": group_id, "message_id": canonical["message_id"],
                    "client_message_id": client_message_id, "timestamp": canonical["timestamp"],
                    "type": canonical["type"],
                })
                if created and is_public_room:
                    public_room_message_expiry_service.schedule_public_room_message_expiration_from_payload(
                        current_app._get_current_object(), group_id=normalized_group_id, payload=canonical,
                    )
                return

            side_effects_enqueued = async_task_service.enqueue_group_message_side_effects(
                sender=sender,
                group_id=normalized_group_id,
                message_payload=payload,
                expected_membership_version=membership_version,
                source="socket.send_group_message",
            )
            if not side_effects_enqueued:
                if async_task_service.should_fallback_inline(
                    task_type=async_task_service.TASK_TYPE_GROUP_MESSAGE_SIDE_EFFECTS
                ):
                    group_notification_service.dispatch_group_message_side_effects(
                        sender=sender,
                        group_id=normalized_group_id,
                        message_payload=payload,
                        expected_membership_version=membership_version,
                    )
                else:
                    logger.error("group_side_effects_unavailable")
                    emit_group_message_error(
                        "Group messaging is temporarily unavailable. Please retry.",
                        "group_side_effects_unavailable",
                    )
                    return

            canonical_payload, created = message_service.store_group_message_metadata(
                payload,
                normalized_group_id,
            )
            if not created:
                emit(
                    "group_message_sent",
                    {
                        "group_id": group_id,
                        "message_id": canonical_payload["message_id"],
                        "client_message_id": canonical_payload.get("client_message_id"),
                        "timestamp": canonical_payload["timestamp"],
                        "type": canonical_payload["type"],
                    },
                )
                return

            message_repository.record_group_conversation_timestamp(
                normalized_group_id,
                canonical_payload.get("timestamp"),
            )
            if is_public_room:
                public_room_message_expiry_service.schedule_public_room_message_expiration_from_payload(
                    current_app._get_current_object(),
                    group_id=normalized_group_id,
                    payload=canonical_payload,
                )

            member_usernames = list(dict.fromkeys(
                group_repository.get_group_member_usernames(normalized_group_id)
            ))
            delivery_guard = GroupDeliveryGuard(
                normalized_group_id,
                expected_membership_version=membership_version,
            )
            delivered_count = 0
            recipient_payloads = message_repository.build_group_message_payloads_for_recipients(
                canonical_payload,
                member_usernames,
            )
            rooms = durable_messaging.legacy_rooms(member_usernames, canonical_payload, normalized_group_id)
            for member_username in member_usernames:
                if member_username not in rooms or not delivery_guard.can_dispatch_to(member_username):
                    continue
                authorized_sids = _authorized_group_sids(
                    member_username, normalized_group_id, account_room=rooms[member_username])
                if not authorized_sids:
                    continue
                recipient_payload = recipient_payloads.get(member_username)
                if not isinstance(recipient_payload, dict):
                    continue
                for sid in authorized_sids:
                    socketio.emit("new_group_message", recipient_payload, room=sid)
                delivered_count += 1
            logger.debug(
                "Emitting new_group_message for group %s from %s to %d members",
                normalized_group_id, sender, delivered_count,
            )

            emit("group_message_sent", {
                "group_id": group_id,
                "message_id": canonical_payload["message_id"],
                "client_message_id": canonical_payload.get("client_message_id"),
                "timestamp": canonical_payload["timestamp"],
                "type": canonical_payload["type"],
            })

        except (PoolTimeout, OperationalError):
            raise
        except Exception as exc:
            logger.error("send_group_message error=%s", type(exc).__name__)
            emit_group_message_error("Failed to send group message", "group_send_failed")

    @socketio.on("get_contacts_status")
    def handle_get_contacts_status(data=None):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        page = 1
        limit = 20
        if isinstance(data, dict):
            try:
                page = int(data.get("page", 1))
            except (TypeError, ValueError):
                page = 1
            try:
                limit = int(data.get("limit", 20))
            except (TypeError, ValueError):
                limit = 20

        from app.services import contact_service
        result = contact_service.get_contacts_with_message_status(
            username, page=page, limit=limit
        )
        emit("contacts_status", result)

    @socketio.on("ack_group_messages")
    def handle_ack_group_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_ids = data.get("message_ids")
        if not group_id:
            emit("message_error", {"error": "group_id is required"})
            return
        if not isinstance(message_ids, list) or not message_ids:
            emit("message_error", {"error": "message_ids must be a non-empty list"})
            return

        from app.repositories import user_repository, group_repository
        normalized_message_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        if not normalized_message_ids:
            emit("message_error", {"error": "message_ids must contain valid ids"})
            return

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        if durable_messaging.enabled():
            return scoped_legacy_receipts(username, normalized_message_ids, False, group_id=group_id)
        removed, removed_payloads = message_service.ack_group_messages_with_payloads(
            username, group_id, normalized_message_ids
        )
        delivered_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        delivered_pairs = [
            (payload.get("from"), payload.get("message_id"))
            for payload in removed_payloads
            if payload.get("message_id") and payload.get("from") != username
        ]
        destinations = durable_messaging.sender_rooms([(mid, sender, group_id) for sender, mid in delivered_pairs])
        for sender, message_id in delivered_pairs:
            if message_id not in destinations:
                continue
            socketio.emit(
                "group_message_delivered",
                {
                    "group_id": group_id,
                    "message_id": message_id,
                    "delivered_to": username,
                    "delivered_at": delivered_at,
                },
                room=destinations[message_id],
            )

        emit("ack_group_confirmed", {"group_id": group_id, "removed": removed})
        group = group_repository.get_group_by_id(group_id)
        _emit_pending_group_messages_chunk(
            username=username,
            group_id=group_id,
            group_name=group.name if group else "Group Chat",
        )

    @socketio.on("mark_read_group_messages")
    def handle_mark_read_group_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_ids = data.get("message_ids")
        if not group_id or not isinstance(message_ids, list) or not message_ids:
            emit("message_error", {"error": "group_id and message_ids are required"})
            return

        from app.repositories import user_repository, group_repository

        normalized_message_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        if not normalized_message_ids:
            emit("message_error", {"error": "message_ids must contain valid ids"})
            return

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        if durable_messaging.enabled():
            return scoped_legacy_receipts(username, normalized_message_ids, True, group_id=group_id)
        marked, seen_payloads = message_service.mark_group_messages_seen_with_payloads(
            username=username,
            group_id=group_id,
            message_ids=normalized_message_ids,
        )
        if marked <= 0:
            emit("group_read_confirmed", {"group_id": group_id, "marked": 0})
            return

        seen_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        delivered_at = seen_at
        destinations = durable_messaging.sender_rooms([
            (item.get("message_id"), item.get("from"), group_id) for item in seen_payloads])
        for payload in seen_payloads:
            sender = payload.get("from")
            message_id = payload.get("message_id")
            if not sender or message_id not in destinations or sender == username:
                continue

            if payload.get("delivered_now"):
                socketio.emit(
                    "group_message_delivered",
                    {
                        "group_id": group_id,
                        "message_id": message_id,
                        "delivered_to": username,
                        "delivered_at": delivered_at,
                    },
                    room=destinations[message_id],
                )

            socketio.emit(
                "group_message_seen",
                {
                    "group_id": group_id,
                    "message_id": message_id,
                    "seen_by": username,
                    "seen_at": seen_at,
                },
                room=destinations[message_id],
            )

        emit("group_read_confirmed", {"group_id": group_id, "marked": marked})

    @socketio.on("get_group_delivered_messages")
    def handle_get_group_delivered_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_ids = data.get("message_ids")
        if not group_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "group_id and message_ids are required"})
            return

        from app.repositories import user_repository, group_repository

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        delivered_ids = message_service.get_group_delivered_message_ids(
            group_id=group_id,
            message_ids=normalized_ids,
            sender_username=username,
        )
        emit(
            "group_delivered_messages_status",
            {
                "group_id": group_id,
                "message_ids": delivered_ids,
            },
        )

    @socketio.on("get_group_seen_messages")
    def handle_get_group_seen_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_ids = data.get("message_ids")
        if not group_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "group_id and message_ids are required"})
            return

        from app.repositories import user_repository, group_repository

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        seen_ids = message_service.get_group_seen_message_ids(
            group_id=group_id,
            message_ids=normalized_ids,
            sender_username=username,
        )
        emit(
            "group_seen_messages_status",
            {
                "group_id": group_id,
                "message_ids": seen_ids,
            },
        )

    def durable_delete(data, operation):
        group = operation.startswith("delete_group_")
        local = operation.endswith("_for_me")
        account = session.get("username")
        if not account or not isinstance(data, dict):
            emit("message_error", {"error": "Invalid deletion request"})
            return
        mid = data.get("message_id")
        scope = "group_id" if group else "chat_id"
        destination = data.get(scope)
        if (not isinstance(mid, str) or not mid.strip() or len(mid) > 64 or
                (group and (not str(destination).isascii() or not str(destination).isdigit()
                            or len(str(destination)) > 10 or not 0 < int(destination) <= 2147483647)) or
                (not group and (not isinstance(destination, str) or not destination.strip()))):
            emit("message_error", {"error": "Invalid deletion request"})
            return
        fields = {"message_id": mid.strip(), scope: int(destination) if group else destination.strip()}
        code, targets = durable_messaging.delete_message(
            account, session.get("account_created_at"), fields["message_id"], local=local,
            group_id=fields.get("group_id"), chat_id=fields.get("chat_id"))
        if code:
            reason = {"delete_not_found": "Message not found", "delete_forbidden": "Deletion not allowed",
                      "not_group_member": "You are not a member of this group"}.get(code, "Account unavailable")
            emit("message_error", dict(fields, operation=operation, code=code, error=reason))
            return
        prefix = "group_message" if group else "message"
        suffix = "_for_me" if local else ""
        emit(f"{prefix}_delete{suffix}_confirmed", fields)
        event = f"{prefix}_deleted{suffix}"
        payload = dict(fields, deleted_by=account, deleted_at=datetime.now(timezone.utc).isoformat())
        for target, room in targets.items():
            notice = payload if group or target == account else dict(payload, chat_id=account)
            try:
                socketio.emit(event, notice, room=room)
                message_service.queue_message_deletion_event(room, event, notice)
            except Exception as error:
                # The SQL tombstone and sync trigger committed before this advisory notification.
                logger.warning("delete_notification_failed class=%s", type(error).__name__)

    @socketio.on("delete_message")
    @retryable_database_errors
    def handle_delete_message(data):
        if durable_messaging.enabled():
            return durable_delete(data, "delete_message")
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        message_id = (data.get("message_id") or "").strip()
        chat_id = (data.get("chat_id") or "").strip()
        if not message_id or not chat_id:
            emit("message_error", {"error": "message_id and chat_id are required"})
            return

        meta = message_service.get_message_metadata(message_id)
        if not meta or meta.get("type") != "private":
            emit("message_error", {"error": "Message not found"})
            return

        sender = meta.get("sender")
        recipient = meta.get("recipient")
        if username not in {sender, recipient}:
            emit("message_error", {"error": "Not allowed to delete this message"})
            return
        counterpart = recipient if sender == username else sender

        if not counterpart:
            emit("message_error", {"error": "Unable to resolve message recipient"})
            return
        if counterpart != chat_id:
            emit("message_error", {"error": "Message not found in this chat"})
            return

        targets = durable_messaging.legacy_rooms([counterpart, username], meta)
        if targets.get(username) != session["messaging_room"]:
            emit("message_error", {"error": "Message unavailable"})
            return
        message_service.ack_messages(counterpart, [message_id])
        message_service.mark_private_message_deleted(
            username=counterpart,
            chat_id=username,
            message_id=message_id,
        )
        payload = {
            "chat_id": username,
            "message_id": message_id,
            "deleted_by": username,
            "deleted_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        }
        for room in targets.values():
            socketio.emit("message_deleted", payload, room=room)
            message_service.queue_message_deletion_event(room, "message_deleted", payload)
        message_service.delete_message_metadata(message_id)
        emit("message_delete_confirmed", {"message_id": message_id, "chat_id": counterpart})

    @socketio.on("delete_message_for_me")
    @retryable_database_errors
    def handle_delete_message_for_me(data):
        if durable_messaging.enabled():
            return durable_delete(data, "delete_message_for_me")
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        message_id = (data.get("message_id") or "").strip()
        chat_id = (data.get("chat_id") or "").strip()
        if not message_id or not chat_id:
            emit("message_error", {"error": "message_id and chat_id are required"})
            return

        meta = message_service.get_message_metadata(message_id)
        if not meta or meta.get("type") != "private":
            emit("message_error", {"error": "Message not found"})
            return

        sender = meta.get("sender")
        recipient = meta.get("recipient")
        if username not in {sender, recipient}:
            emit("message_error", {"error": "Not allowed to delete this message"})
            return
        counterpart = recipient if sender == username else sender
        if counterpart != chat_id:
            emit("message_error", {"error": "Message not found in this chat"})
            return

        deleted = message_service.mark_private_message_deleted_for_user(
            username=username,
            chat_id=counterpart,
            message_id=message_id,
        )
        if not deleted:
            emit("message_error", {"error": "Message not found in this chat"})
            return

        payload = {
            "chat_id": counterpart,
            "message_id": message_id,
            "deleted_by": username,
            "deleted_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        }
        room = session["messaging_room"]
        socketio.emit("message_deleted_for_me", payload, room=room)
        message_service.queue_message_deletion_event(room, "message_deleted_for_me", payload)
        emit("message_delete_for_me_confirmed", {"message_id": message_id, "chat_id": counterpart})

    @socketio.on("get_deleted_messages")
    def handle_get_deleted_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        chat_id = (data.get("chat_id") or "").strip()
        message_ids = data.get("message_ids")
        if not chat_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "chat_id and message_ids are required"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        deleted_ids = message_service.get_private_deleted_message_ids(
            username=username,
            chat_id=chat_id,
            message_ids=normalized_ids,
        )
        emit(
            "deleted_messages_status",
            {
                "chat_id": chat_id,
                "message_ids": deleted_ids,
            },
        )

    @socketio.on("delete_group_message")
    @retryable_database_errors
    def handle_delete_group_message(data):
        if durable_messaging.enabled():
            return durable_delete(data, "delete_group_message")
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_id = (data.get("message_id") or "").strip()
        if not group_id or not message_id:
            emit("message_error", {"error": "group_id and message_id are required"})
            return

        from app.repositories import user_repository, group_repository, message_repository

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        meta = message_service.get_message_metadata(message_id)
        if not meta or int(meta.get("group_id") or -1) != int(group_id):
            emit("message_error", {"error": "Message not found in this group"})
            return
        if meta.get("sender") != username:
            emit("message_error", {"error": "Only sender can delete for everyone"})
            return

        member_usernames = group_repository.get_group_member_usernames(group_id)
        rooms = durable_messaging.legacy_rooms(member_usernames, meta, int(group_id))
        if rooms.get(username) != session["messaging_room"]:
            emit("message_error", {"error": "Message unavailable"})
            return
        message_service.mark_group_message_deleted(username=username, group_id=group_id, message_id=message_id)
        for member_username in rooms:
            message_repository.ack_group_messages(member_username, group_id, [message_id])

        payload = {
            "group_id": group_id,
            "message_id": message_id,
            "deleted_by": username,
            "deleted_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        }
        for room in rooms.values():
            socketio.emit("group_message_deleted", payload, room=room)

        for member_username, room in rooms.items():
            if member_username == username:
                continue
            message_service.mark_group_message_deleted(
                username=member_username,
                group_id=group_id,
                message_id=message_id,
            )
            message_service.queue_message_deletion_event(
                room,
                "group_message_deleted",
                payload,
            )

        message_service.delete_message_metadata(message_id)
        emit("group_message_delete_confirmed", {"group_id": group_id, "message_id": message_id})

    @socketio.on("delete_group_message_for_me")
    @retryable_database_errors
    def handle_delete_group_message_for_me(data):
        if durable_messaging.enabled():
            return durable_delete(data, "delete_group_message_for_me")
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_id = (data.get("message_id") or "").strip()
        if not group_id or not message_id:
            emit("message_error", {"error": "group_id and message_id are required"})
            return

        from app.repositories import user_repository, group_repository

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        meta = message_service.get_message_metadata(message_id)
        if not meta or int(meta.get("group_id") or -1) != int(group_id):
            emit("message_error", {"error": "Message not found in this group"})
            return

        deleted = message_service.mark_group_message_deleted_for_user(
            username=username,
            group_id=group_id,
            message_id=message_id,
        )
        if not deleted:
            emit("message_error", {"error": "Message not found in this group"})
            return

        payload = {
            "group_id": int(group_id),
            "message_id": message_id,
            "deleted_by": username,
            "deleted_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        }
        room = session["messaging_room"]
        socketio.emit("group_message_deleted_for_me", payload, room=room)
        message_service.queue_message_deletion_event(
            room,
            "group_message_deleted_for_me",
            payload,
        )
        emit("group_message_delete_for_me_confirmed", {"group_id": group_id, "message_id": message_id})

    @socketio.on("get_group_deleted_messages")
    def handle_get_group_deleted_messages(data):
        username = session.get("username")
        if username and reject_retired_socket(username):
            return
        if not username:
            emit("message_error", {"error": "Unauthorized"})
            return

        if not isinstance(data, dict):
            emit("message_error", {"error": "Invalid payload"})
            return

        group_id = data.get("group_id")
        message_ids = data.get("message_ids")
        if not group_id or not isinstance(message_ids, list):
            emit("message_error", {"error": "group_id and message_ids are required"})
            return

        from app.repositories import user_repository, group_repository

        user = user_repository.get_by_username(username)
        if not user or not group_repository.is_member(group_id, user.id):
            emit("message_error", {"error": "You are not a member of this group"})
            return

        normalized_ids = [
            msg_id.strip()
            for msg_id in message_ids
            if isinstance(msg_id, str) and msg_id.strip()
        ]
        deleted_ids = message_service.get_group_deleted_message_ids(
            username=username,
            group_id=group_id,
            message_ids=normalized_ids,
        )
        emit(
            "group_deleted_messages_status",
            {
                "group_id": group_id,
                "message_ids": deleted_ids,
            },
        )

    _start_presence_maintenance_loop()
    _registered = True
