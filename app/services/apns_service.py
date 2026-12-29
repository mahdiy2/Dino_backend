import hashlib
import os
import time
from functools import lru_cache
from pathlib import Path

import httpx
import jwt
from flask import current_app

from app.db import db
from app.services.push_notification_service import can_deliver, registration_cutoff

_REGISTRATION_SECONDS = 30 * 24 * 60 * 60
_NOTIFICATION_SECONDS = 300


class ApnsRegistration(db.Model):
    __tablename__ = "apns_registrations"

    installation_id = db.Column(db.String(36), primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="CASCADE"), index=True)
    environment = db.Column(db.String(12))
    account = db.Column(db.String(80), index=True, nullable=False)
    token = db.Column(db.String(512), nullable=False)
    token_digest = db.Column(db.String(64), unique=True, nullable=False)
    expires_at = db.Column(db.BigInteger(), index=True, nullable=False)


def _configuration():
    topic = os.environ.get("APNS_TOPIC")
    team = os.environ.get("APNS_TEAM_ID")
    key_id = os.environ.get("APNS_KEY_ID")
    key_path = os.environ.get("APNS_PRIVATE_KEY_FILE")
    environment = os.environ.get("APNS_ENVIRONMENT", "sandbox")
    if not (topic and team and key_id and key_path) or environment not in {"sandbox", "production"}:
        return None
    endpoint = "https://api.sandbox.push.apple.com" if environment == "sandbox" else "https://api.push.apple.com"
    return endpoint, topic, team, key_id, key_path


def register(installation_id, account, token, environment=None):
    from app.models.user_model import User
    user = User.query.filter_by(username=account, is_suspended=False).one()
    now = int(time.time())
    digest = hashlib.sha256(token.encode("ascii")).hexdigest()
    ApnsRegistration.query.filter(ApnsRegistration.expires_at <= now).delete(synchronize_session=False)
    ApnsRegistration.query.filter(
        ApnsRegistration.token_digest == digest,
        ApnsRegistration.installation_id != installation_id,
    ).delete(synchronize_session=False)
    db.session.merge(ApnsRegistration(
        installation_id=installation_id, account=account, user_id=user.id, token=token,
        environment=environment or os.getenv("APNS_ENVIRONMENT", "sandbox"),
        token_digest=digest, expires_at=now + _REGISTRATION_SECONDS,
    ))
    db.session.commit()


def revoke(installation_id, account):
    ApnsRegistration.query.filter_by(
        installation_id=installation_id, account=account,
    ).delete(synchronize_session=False)
    db.session.commit()


def enqueue_notification(account, kind, event_id, *, sender=None, group_id=None, canonical=False):
    if outbox_enabled():
        return
    if event_id is None or _configuration() is None:
        return
    from app.services import async_task_service

    notification = {"account": account, "kind": kind, "eventId": str(event_id)}
    if sender is not None:
        notification["sender"] = sender
    if group_id is not None:
        notification["groupId"] = group_id
    return async_task_service.enqueue_task(
        task_type=async_task_service.TASK_TYPE_APNS,
        payload={"notification": notification, "canonical": canonical, "expires_at": int(time.time()) + _NOTIFICATION_SECONDS},
        source="notifications.apns",
    )


@lru_cache(maxsize=4)
def _provider_token(team, key_id, key_path, issued_at):
    return jwt.encode(
        {"iss": team, "iat": issued_at}, Path(key_path).read_bytes(),
        algorithm="ES256", headers={"kid": key_id},
    )


def process_notification_task(payload):
    config = _configuration()
    now = int(time.time())
    expires_at = min(payload["expires_at"], now + _NOTIFICATION_SECONDS)
    notification = payload["notification"]
    if config is None or expires_at <= now or not can_deliver(notification):
        return
    cutoff = registration_cutoff(payload, _REGISTRATION_SECONDS)
    if cutoff is None:
        return
    from app.models.user_model import User
    registrations = ApnsRegistration.query.join(User, User.id == ApnsRegistration.user_id).filter(
        User.username == notification["account"],
        ApnsRegistration.environment == os.getenv("APNS_ENVIRONMENT", "sandbox"),
        ApnsRegistration.account == notification["account"], ApnsRegistration.expires_at > max(now, cutoff),
    ).all()
    # Provider calls can take seconds. Snapshot only the queried destinations.
    for target in registrations:
        db.session.expunge(target)
    db.session.commit()
    if not registrations:
        return

    endpoint, topic, team, key_id, key_path = config
    issued_at = now - now % 1800
    try:
        auth = _provider_token(team, key_id, key_path, issued_at)
    except (OSError, jwt.PyJWTError, ValueError, TypeError):
        current_app.logger.warning("APNs signing key could not be loaded")
        return
    collapse_id = hashlib.sha256(f"{notification['kind']}:{notification['eventId']}".encode()).hexdigest()
    headers = {
        "authorization": f"bearer {auth}",
        "apns-topic": topic,
        "apns-push-type": "alert",
        "apns-priority": "10",
        "apns-expiration": str(expires_at),
        "apns-collapse-id": collapse_id,
    }
    body = "You have new activity." if notification["kind"] == "activity" else "You have a new message."
    data = {"aps": {"alert": {"title": "SecMessage", "body": body}}, "destination": notification}
    retry = False
    with httpx.Client(base_url=endpoint, http2=True, timeout=5) as transport:
        for registration in registrations:
            try:
                response = transport.post(f"/3/device/{registration.token}", headers=headers, json=data)
            except httpx.RequestError:
                retry = True
                continue
            if response.status_code == 410:
                ApnsRegistration.query.filter_by(
                    installation_id=registration.installation_id,
                    token_digest=registration.token_digest,
                    expires_at=registration.expires_at,
                ).delete(synchronize_session=False)
            elif response.status_code == 429 or response.status_code >= 500:
                retry = True
            elif response.status_code != 200:
                current_app.logger.warning("APNs rejected a notification with HTTP %s", response.status_code)
    db.session.commit()
    if retry:
        raise RuntimeError("APNs delivery failed transiently")


def outbox_enabled():
    return os.getenv("APNS_OUTBOX_ENABLED") == "1"


class InvalidDevice(Exception):
    pass


class InvalidAlert(Exception):
    pass


def alert(content):
    """Render the safe fallback first. Only the extension can reveal chat text."""
    import json
    data, _, public = content
    kind = data["kind"]
    dest = dict(account=data["account"], eventId=data["event_id"], kind=kind,
                deliveryId=data["delivery_id"])
    if "sender" in data:
        dest["sender"] = data["sender"]
    if "group_id" in data:
        dest["groupId"] = int(data["group_id"])
    chat = kind in ("private", "group")
    thread = hashlib.sha256(json.dumps([data["account"], kind, data.get("group_id")
        or data.get("sender") or data["event_id"]]).encode()).hexdigest()
    text = {"title": "DinoSocial", "body": "You have a new message." if chat else "You have new activity."}
    body = {"aps": {"alert": text, "sound": "default", "thread-id": thread,
                    "mutable-content": 1}, "destination": dest}
    if kind == "announcement":
        if public:
            text.update(title=data["title"], body=data["body"])
        else:
            body["announcement"] = dict(title=data["title"], body=data["body"])
    if chat:
        body["preview"] = {k: data[k] for k in ("ciphertext", "wrapped", "count", "group_name") if k in data}
    def encode():
        return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()
    if len(encode()) > 4096:
        body.pop("preview", None)
        body.pop("announcement", None)
    if len(encode()) > 4096:
        raise InvalidAlert()
    return thread, encode()


def send_device(device, content, ttl):
    endpoint, topic, team, key_id, path = _configuration()
    now = int(time.time())
    thread, body = alert(content)
    headers = {"authorization": "bearer " + _provider_token(team, key_id, path, now-now%1800),
               "apns-topic": topic, "apns-push-type": "alert", "apns-priority": "10" if content[1] else "5",
               "apns-expiration": str(now + int(ttl.total_seconds())),
               "apns-collapse-id": thread, "content-type": "application/json"}
    with httpx.Client(base_url=endpoint, http2=True, timeout=5) as client:
        response = client.post("/3/device/"+device.token, headers=headers, content=body)
    if response.status_code == 200:
        return
    if response.status_code == 410 or (response.status_code == 400 and
            response.json().get("reason") == "BadDeviceToken"):
        raise InvalidDevice()
    if response.status_code in (400, 413):
        raise InvalidAlert()
    raise RuntimeError("APNs delivery unavailable")
