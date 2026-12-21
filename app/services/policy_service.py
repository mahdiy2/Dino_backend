import hashlib
import hmac
import os

from flask import current_app
from sqlalchemy.exc import IntegrityError

from app.db import db
from app.models.policy_model import DeletedAccount, TermsAcceptance
from app.repositories import user_repository

TERMS_VERSION = "1"
TERMS_REQUIRED = {"code": "terms_required", "error": "Accept the current terms before sharing."}


def terms_status(username):
    user = user_repository.get_by_username(username)
    return bool(user and db.session.get(TermsAcceptance, (user.id, TERMS_VERSION)))


def accept_terms(username):
    user = user_repository.get_by_username(username)
    if not user:
        return False
    if not db.session.get(TermsAcceptance, (user.id, TERMS_VERSION)):
        db.session.add(TermsAcceptance(user_id=user.id, version=TERMS_VERSION))
        try:
            db.session.commit()
        except IntegrityError:
            db.session.rollback()
            return terms_status(username)
    return True


def terms_required(username, *, account_id=None):
    enabled = os.getenv("TERMS_ENFORCEMENT_ENABLED", "false").strip().lower() in {"1", "true", "yes"}
    if not enabled:
        return False
    if account_id is not None:
        return db.session.get(TermsAcceptance, (account_id, TERMS_VERSION)) is None
    return not terms_status(username)


def account_digest(username):
    secret = current_app.config["JWT_SECRET_KEY"].encode()
    return hmac.new(secret, b"deleted-account:" + username.encode(), hashlib.sha256).hexdigest()


def messaging_account(user):
    """Stable local partition across refresh and key changes, distinct on name reuse."""
    identity = f"dino-messaging-v1:{user.id}:{user.created_at.isoformat(timespec='microseconds')}"
    return hashlib.sha256(identity.encode("ascii")).hexdigest()


def recipient_binding(user):
    """Opaque comparison value for private destinations, independent of key rotation."""
    secret = current_app.config["JWT_SECRET_KEY"].encode()
    return hmac.new(secret, b"private-recipient-v1:" + messaging_account(user).encode("ascii"),
                    hashlib.sha256).hexdigest()


def messaging_room(user):
    # Longer than the 80-character username limit, disjoint from group and SID rooms.
    return "dino:messaging:account:" + messaging_account(user)


def may_read_legacy_events(username):
    # A username-only list cannot prove ownership across account deletion.
    return db.session.get(DeletedAccount, account_digest(username)) is None


def token_revoked(claims):
    username = claims.get("sub")
    if not isinstance(username, str):
        return False
    row = db.session.get(DeletedAccount, account_digest(username))
    if row and claims.get("iat", 0) <= row.revoked_through:
        return True
    if "messaging_account" not in claims:
        return False  # Already issued tokens retain the existing revocation policy.
    user = user_repository.get_by_username(username)
    return user is None or claims["messaging_account"] != messaging_account(user)
