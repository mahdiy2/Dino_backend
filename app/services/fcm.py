"""Transactional mobile push outbox. Payloads are rebuilt at delivery time."""
import json
import os
import random
import time
from datetime import datetime, timedelta

from sqlalchemy import event
from app.db import db
from app.services import apns_service as apple
from app.models.user_model import User
from app.models.activity_notification_model import ActivityNotification
from app.models.chat_message_model import PrivateMessage, GroupMessage, GroupMessageRecipient
from app.models.chat_message_model import PrivateMessageUserDelete, GroupMessageUserDelete


def enabled():
    return os.getenv("FCM_ENABLED") == "1"


class Device(db.Model):
    __tablename__ = "android_device"
    id = db.Column(db.String(36), primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="CASCADE"), index=True, nullable=False)
    token = db.Column(db.String(2048), unique=True, nullable=False)
    registered = db.Column(db.DateTime, nullable=False)


class Campaign(db.Model):
    __tablename__ = "android_campaign"
    id = db.Column(db.String(36), primary_key=True)
    platform = db.Column(db.String(12), default="android", nullable=False)
    admin = db.Column(db.Integer, nullable=False)
    title = db.Column(db.String(120), nullable=False)
    body = db.Column(db.String(600), nullable=False)
    audience = db.Column(db.JSON, nullable=False)
    urgent = db.Column(db.Boolean, default=False)
    created = db.Column(db.DateTime, default=datetime.utcnow)
    cursor = db.Column(db.Integer, default=0)
    upper = db.Column(db.Integer, nullable=False)
    done = db.Column(db.Boolean, default=False)


class DeliveryFields:
    id = db.Column(db.Integer, primary_key=True)
    device = db.Column(db.String(36), nullable=False)
    uid = db.Column(db.Integer, nullable=False)
    ref = db.Column(db.String(80), nullable=False)
    campaign = db.Column(db.String(36), index=True)
    expires = db.Column(db.DateTime, nullable=False)
    due = db.Column(db.DateTime, index=True)
    queued = db.Column(db.DateTime, default=datetime.utcnow)
    accepted = db.Column(db.DateTime)
    received = db.Column(db.DateTime)
    posted = db.Column(db.DateTime)
    opened = db.Column(db.DateTime)
    attempts = db.Column(db.Integer, default=0)
    status = db.Column(db.String(32), default="queued")


class IosDelivery(DeliveryFields, db.Model):
    __tablename__ = "ios_delivery"
    __table_args__ = (db.UniqueConstraint("device", "uid", "ref"),)


class Delivery(DeliveryFields, db.Model):
    __tablename__ = "android_delivery"
    __table_args__ = (db.UniqueConstraint("device", "uid", "ref"),)


def queue(connection, devices, ref, expiry, campaign=None, model=Delivery):
    if not devices:
        return
    if connection.dialect.name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert
    else:
        from sqlalchemy.dialects.postgresql import insert
    now = datetime.utcnow()
    connection.execute(insert(model.__table__).on_conflict_do_nothing(), [
        dict(device=d, uid=u, ref=ref, expires=expiry, due=now, campaign=campaign)
        for d, u in devices])


def apple_targets(connection, condition):
    reg = apple.ApnsRegistration
    return connection.execute(db.select(reg.installation_id, User.id).join(
        User, User.id == reg.user_id).where(User.username == reg.account, condition, reg.expires_at > int(time.time()),
        reg.environment == os.getenv("APNS_ENVIRONMENT", "sandbox"))).all()


def chat(mid, timestamp, names):
    if names and apple.outbox_enabled():
        conn = db.session.connection()
        queue(conn, apple_targets(conn, User.username.in_(names)), "m:"+mid,
              timestamp+timedelta(minutes=5), model=IosDelivery)
    if enabled() and names:
        devices = db.session.query(Device.id, Device.user_id).join(User).filter(
            User.username.in_(names), Device.registered <= timestamp).all()
        queue(db.session.connection(), devices, "m:"+mid, timestamp+timedelta(minutes=5))


@event.listens_for(ActivityNotification, "after_insert")
def activity(mapper, connection, item):
    extra = json.loads(item.extra) if item.kind == "announcement" else {}
    campaign = extra.get("campaign")
    platform = extra.get("platform", "all")
    if apple.outbox_enabled() and platform != "android":
        queue(connection, apple_targets(connection, User.id == item.recipient_id),
              "a:"+str(item.id), item.created_at+timedelta(days=1), campaign, IosDelivery)
    if enabled() and platform != "ios":
        devices = connection.execute(db.select(Device.id, Device.user_id).where(
            Device.user_id == item.recipient_id)).all()
        queue(connection, devices, "a:"+str(item.id), item.created_at+timedelta(days=1), campaign)


def expand():
    c = Campaign.query.filter_by(done=False).with_for_update(skip_locked=True).first()
    if not c:
        db.session.rollback()
        return False
    users = User.query.filter(User.id > c.cursor, User.id <= c.upper,
                              User.is_suspended.is_(False), User.created_at <= c.created)
    if c.audience:
        users = users.filter(User.id.in_(c.audience))
    batch = users.order_by(User.id).limit(200).all()
    for user in batch:
        db.session.add(ActivityNotification(recipient_id=user.id, actor_id=c.admin,
            kind="announcement", created_at=c.created, extra=json.dumps(dict(
                campaign=c.id, platform=c.platform, post_text_preview=c.title, comment_preview=c.body))))
        c.cursor = user.id
    c.done = len(batch) < 200
    db.session.commit()
    return True


def payload(job, user):
    from app.services.message_push import canonical_notification
    from app.services.push_notification_service import can_deliver
    ref = job.ref[2:]
    data = dict(account=user.username, event_id=ref, delivery_id=str(job.id))
    if job.ref.startswith("a:"):
        item = ActivityNotification.query.filter_by(id=int(ref), recipient_id=user.id, is_read=False).first()
        if not item:
            return
        data.update(kind="activity", activity=item.kind)
        if job.campaign:
            c = db.session.get(Campaign, job.campaign)
            data.update(kind="announcement", title=c.title, body=c.body)
            return data, c.urgent, not c.audience
        return data, item.kind in ("story_reply", "story_mention"), False
    n = canonical_notification(user, ref)
    if not n or not can_deliver(n):
        return
    data["kind"] = n["kind"]
    if n["kind"] == "private":
        rows = PrivateMessage.query.filter_by(recipient_username=user.username,
            sender_username=n["sender"], seen_at=None, deleted_for_everyone=False)
        rows = rows.filter(~db.exists().where(PrivateMessageUserDelete.message_id == PrivateMessage.message_id,
            PrivateMessageUserDelete.username == user.username))
        msg = rows.filter_by(message_id=ref).first()
        key = msg and msg.encrypted_key
    else:
        data["group_id"] = str(n["groupId"])
        from app.models.group_model import Group
        group = db.session.get(Group, n["groupId"])
        if group:
            data["group_name"] = group.name
        rows = GroupMessageRecipient.query.filter_by(recipient_username=user.username,
            group_id=n["groupId"], seen_at=None)
        rows = rows.join(GroupMessage, GroupMessage.message_id == GroupMessageRecipient.message_id).filter(
            GroupMessage.deleted_for_everyone.is_(False),
            (GroupMessage.expires_at.is_(None) | (GroupMessage.expires_at > datetime.utcnow())),
            ~db.exists().where(GroupMessageUserDelete.message_id == GroupMessageRecipient.message_id,
                GroupMessageUserDelete.username == user.username))
        recipient = rows.filter(GroupMessageRecipient.message_id == ref).first()
        if not recipient:
            return
        msg = GroupMessage.query.filter_by(message_id=ref).first()
        key = recipient.encrypted_key
    if not msg:
        return
    data.update(sender=msg.sender_username, count=str(rows.count()), sequence=str(msg.id))
    if key and msg.encrypted_message and msg.message_type == "text":
        preview = dict(data, ciphertext=msg.encrypted_message, wrapped=key)
        if len(json.dumps(preview).encode()) < 3500:
            data = preview
    return data, True, False


def send(token, content, ttl):
    import firebase_admin
    from firebase_admin import messaging as m
    try:
        firebase_admin.get_app()
    except ValueError:
        firebase_admin.initialize_app(options={"httpTimeout": 10})
    data, high, public = content
    message = m.Message(token=token, data=data,
        notification=m.Notification(title=data["title"], body=data["body"]) if public else None,
        android=m.AndroidConfig(priority="high" if high else "normal", ttl=ttl,
            notification=m.AndroidNotification(channel_id="announcements",
                tag="announcement-"+data["event_id"]) if public else None))
    m.send(message)


def process(model=Delivery):
    ios = model is IosDelivery
    now = datetime.utcnow()
    job = model.query.filter(model.due <= now).order_by(model.due).with_for_update(
        skip_locked=True).first()
    if not job:
        db.session.rollback()
        return False
    user = db.session.get(User, job.uid)
    if ios:
        reg = apple.ApnsRegistration
        device = user and reg.query.filter_by(installation_id=job.device, account=user.username, user_id=user.id,
            environment=os.getenv("APNS_ENVIRONMENT", "sandbox")).filter(reg.expires_at > int(time.time())).first()
    else:
        device = Device.query.filter_by(id=job.device, user_id=job.uid).first()
    job.attempts += 1
    job.due = None
    job.status = "expired" if job.expires <= now else "skipped"
    if device and user and not user.is_suspended and job.expires > now:
        content = payload(job, user)
        if content:
            try:
                if ios:
                    apple.send_device(device, content, job.expires-now)
                else:
                    send(device.token, content, job.expires-now)
                job.status = "accepted"
                job.accepted = datetime.utcnow()
            except Exception as exc:
                name = type(exc).__name__
                job.status = name[:32]
                if ios and isinstance(exc, apple.InvalidDevice):
                    reg.query.filter_by(installation_id=device.installation_id, token_digest=device.token_digest,
                                        expires_at=device.expires_at).delete()
                elif name == "UnregisteredError":
                    Device.query.filter_by(id=device.id, token=device.token).delete()
                elif name not in ("InvalidAlert", "InvalidArgumentError", "SenderIdMismatchError") and job.attempts < 12:
                    job.due = min(job.expires, now+timedelta(seconds=random.uniform(.5, 1)
                        * min(1800, 2**job.attempts)))
    db.session.commit()
    return True
