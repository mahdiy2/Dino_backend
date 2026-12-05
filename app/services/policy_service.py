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


def terms_required(username):
    enabled = os.getenv("TERMS_ENFORCEMENT_ENABLED", "false").strip().lower() in {"1", "true", "yes"}
    return enabled and not terms_status(username)


def account_digest(username):
    secret = current_app.config["JWT_SECRET_KEY"].encode()
    return hmac.new(secret, b"deleted-account:" + username.encode(), hashlib.sha256).hexdigest()


def token_revoked(claims):
    username = claims.get("sub")
    if not isinstance(username, str):
        return False
    row = db.session.get(DeletedAccount, account_digest(username))
    return bool(row and claims.get("iat", 0) <= row.revoked_through)
