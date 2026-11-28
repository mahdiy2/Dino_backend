import base64
import hashlib
import re

from cryptography.hazmat.primitives.asymmetric import ec
from flask import Blueprint, jsonify, request
from sqlalchemy.exc import IntegrityError

from app.db import db
from app.routes.web_session import (
    WebPushSubscription,
    authenticated_browser_session,
    feature_identity,
    feature_session,
)
from app.services import notification_service, web_push_service

notification_bp = Blueprint("notifications", __name__)


@notification_bp.route("/unread", methods=["GET"])
@feature_session()
def unread():
    username = feature_identity()
    summary = notification_service.get_unread_summary(username)
    return jsonify(summary)


# Chrome supplies Firebase Web Push endpoints. Store only token paths on that provider.
_CHROME_PUSH_ENDPOINT = re.compile(r"https://fcm\.googleapis\.com/(?:fcm/send|wp)/[A-Za-z0-9_:-]+")
_BASE64URL = re.compile(r"[A-Za-z0-9_-]+")


def _decode_key(value, size):
    if not isinstance(value, str) or len(value) != (size * 8 + 5) // 6 or not _BASE64URL.fullmatch(value):
        raise ValueError("Invalid push key")
    decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    if len(decoded) != size or base64.urlsafe_b64encode(decoded).decode().rstrip("=") != value:
        raise ValueError("Invalid push key")
    return decoded


def _validate_public_key(value):
    point = _decode_key(value, 65)
    if point[0] != 4:
        raise ValueError("Expected an uncompressed push public key")
    ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), point)


def _push_reply(payload, status=200):
    return jsonify(payload), status, {"Cache-Control": "no-store"}


@notification_bp.route("/web-push", methods=["GET", "PUT", "DELETE"])
def web_push():
    session, error = authenticated_browser_session(require_origin=request.method != "GET")
    if error is not None:
        return error

    if request.method != "GET" and request.headers.get("X-Dino-Expected-Account") != session.username:
        return _push_reply({"error": "Signed-in account changed"}, 403)

    subscription = db.session.get(WebPushSubscription, session.digest)
    if request.method == "DELETE":
        if subscription is not None:
            db.session.delete(subscription)
            db.session.commit()
        return _push_reply({"registered": False})

    public_key = web_push_service.configured_public_key()
    try:
        _validate_public_key(public_key)
    except ValueError:
        return _push_reply({"error": "Web Push is unavailable"}, 503)

    if request.method == "GET":
        return _push_reply({"publicKey": public_key, "account": session.username, "registered": subscription is not None})

    data = request.get_json(silent=True)
    endpoint = data.get("endpoint") if isinstance(data, dict) else None
    keys = data.get("keys") if isinstance(data, dict) else None
    if (
        not isinstance(endpoint, str) or len(endpoint) > 2048
        or not _CHROME_PUSH_ENDPOINT.fullmatch(endpoint) or not isinstance(keys, dict)
    ):
        return _push_reply({"error": "Invalid Chrome push subscription"}, 400)
    try:
        _validate_public_key(keys.get("p256dh"))
        _decode_key(keys.get("auth"), 16)
    except ValueError:
        return _push_reply({"error": "Invalid Chrome push keys"}, 400)

    if subscription is None:
        subscription = WebPushSubscription(session_digest=session.digest)
        db.session.add(subscription)
    subscription.endpoint_digest = hashlib.sha256(endpoint.encode()).hexdigest()
    subscription.endpoint = endpoint
    subscription.p256dh = keys["p256dh"]
    subscription.auth = keys["auth"]
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        return _push_reply({"error": "Push registration changed, retry with a new subscription"}, 409)
    return _push_reply({"registered": True})
