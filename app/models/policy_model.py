from datetime import datetime

from app.db import db


class TermsAcceptance(db.Model):
    __tablename__ = "terms_acceptances"

    user_id = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="CASCADE"), primary_key=True)
    version = db.Column(db.String(32), primary_key=True)
    accepted_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)


class AccountMediaDeletion(db.Model):
    __tablename__ = "account_media_deletions"
    __table_args__ = {"sqlite_autoincrement": True}

    id = db.Column(db.Integer, primary_key=True)
    object_name = db.Column(db.String(2048), nullable=False)


class DeletedAccount(db.Model):
    __tablename__ = "deleted_accounts"

    account_digest = db.Column(db.String(64), primary_key=True)
    revoked_through = db.Column(db.BigInteger, nullable=False)
