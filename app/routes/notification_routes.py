import base64
import hashlib
import re
from uuid import UUID

from cryptography.hazmat.primitives.asymmetric import ec
from flask import Blueprint, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required
from sqlalchemy.exc import IntegrityError

from app.db import db
from app.routes.web_session import (
    WebPushSubscription,
    authenticated_browser_session,
    feature_identity,
    feature_session,
)
from app.repositories import user_repository
from app.services import fcm, apns_service, notification_service, web_push_service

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


@notification_bp.route("/apns/<uuid:installation_id>", methods=["PUT", "DELETE"])
@jwt_required()
def manage_apns(installation_id: UUID):
    account = get_jwt_identity()
    if request.method == "DELETE":
        apns_service.revoke(str(installation_id), account)
        return "", 204

    user = user_repository.get_by_username(account)
    if user is None or user.is_suspended:
        return _push_reply({"error": "Sign-in required"}, 401)
    data = request.get_json(silent=True)
    token = data.get("deviceToken") if isinstance(data, dict) else None
    if not isinstance(token, str) or not 2 <= len(token) <= 512 or len(token) % 2 or not re.fullmatch(r"[0-9a-fA-F]+", token):
        return _push_reply({"error": "Invalid APNs device token"}, 400)
    try:
        environment = data.get("environment")
        if environment not in (None, "production", "sandbox"):
            return "", 400
        apns_service.register(str(installation_id), account, token.lower(), environment)
    except IntegrityError:
        db.session.rollback()
        return _push_reply({"error": "Registration changed, retry"}, 409)
    return "", 204




@notification_bp.route("/fcm/<uuid:installation_id>", methods=["PUT", "DELETE"])
@jwt_required()
def manage_fcm(installation_id):
    from datetime import datetime
    user = user_repository.get_by_username(get_jwt_identity())
    if not user or user.is_suspended:
        return "", 403
    key = str(installation_id)
    if request.method == "DELETE":
        fcm.Device.query.filter_by(id=key, user_id=user.id).delete()
    else:
        if not fcm.enabled():
            return "", 404
        data = request.get_json(silent=True)
        token = data.get("deviceToken") if isinstance(data, dict) else None
        if not isinstance(token, str) or not re.fullmatch(r"[a-zA-Z0-9_:.-]{20,2048}", token):
            return "", 400
        device = db.session.get(fcm.Device, key)
        if not device:
            device = fcm.Device(id=key)
            db.session.add(device)
        if device.user_id != user.id:
            device.registered = datetime.utcnow()
        device.user_id = user.id
        device.token = token
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        return "", 409
    return "", 204


@notification_bp.post("/apns/<uuid:installation_id>/events/<int:delivery_id>/<stage>", defaults={"ios": True})
@notification_bp.post("/fcm/<uuid:installation_id>/events/<int:delivery_id>/<stage>")
@jwt_required()
def fcm_event(installation_id, delivery_id, stage, ios=False):
    from datetime import datetime
    if stage not in ("received", "posted", "opened"):
        return "", 400
    user = user_repository.get_by_username(get_jwt_identity())
    if not user or user.is_suspended:
        return "", 403
    model = fcm.IosDelivery if ios else fcm.Delivery
    field = getattr(model, stage)
    model.query.filter_by(id=delivery_id, device=str(installation_id),
        uid=user.id).filter(field.is_(None)).update({field: datetime.utcnow()})
    db.session.commit()
    return "", 204
