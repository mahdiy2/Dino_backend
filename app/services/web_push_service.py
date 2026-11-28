import json
import os
import time

from flask import current_app

from app.db import db
from app.repositories import block_repository, group_repository, user_repository
from app.routes.web_session import WebPushSubscription, WebSession

_MAX_AGE_SECONDS = 300


def _sender_config():
    key_file = os.environ.get("WEB_PUSH_VAPID_PRIVATE_KEY_FILE")
    subject = os.environ.get("WEB_PUSH_VAPID_SUBJECT")
    return (key_file, subject) if key_file and subject and os.environ.get("WEB_PUSH_VAPID_PUBLIC_KEY") else None


def configured_public_key():
    return os.environ.get("WEB_PUSH_VAPID_PUBLIC_KEY") if _sender_config() is not None else None


def enqueue_notification(account, kind, event_id, *, sender=None, group_id=None):
    if event_id is None or _sender_config() is None:
        return
    from app.services import async_task_service

    notification = {"account": account, "kind": kind, "eventId": str(event_id)}
    if sender is not None:
        notification["sender"] = sender
    if group_id is not None:
        notification["groupId"] = group_id
    async_task_service.enqueue_task(
        task_type=async_task_service.TASK_TYPE_WEB_PUSH,
        payload={"notification": notification, "expires_at": int(time.time()) + _MAX_AGE_SECONDS},
        source="notifications.web_push",
    )


def _can_deliver(notification):
    account = notification["account"]
    recipient = user_repository.get_by_username(account)
    if recipient is None or recipient.is_suspended:
        return False
    if notification["kind"] == "group":
        return account in group_repository.get_group_member_usernames(notification["groupId"])
    if notification["kind"] == "private":
        sender = user_repository.get_by_username(notification["sender"])
        return (
            sender is not None and not sender.is_suspended
            and not block_repository.has_block_relation(sender.id, recipient.id)
        )
    return notification["kind"] == "activity"


def process_notification_task(payload):
    config = _sender_config()
    remaining = min(_MAX_AGE_SECONDS, payload["expires_at"] - int(time.time()))
    notification = payload["notification"]
    if config is None or remaining <= 0 or not _can_deliver(notification):
        return

    subscriptions = (
        WebPushSubscription.query.join(WebSession, WebPushSubscription.session_digest == WebSession.digest)
        .filter(WebSession.username == notification["account"], WebSession.expires_at > int(time.time()))
        .all()
    )
    if not subscriptions:
        return

    key_file, subject = config
    retry = False
    from py_vapid import VapidException
    from pywebpush import WebPushException

    for subscription in subscriptions:
        try:
            _send(subscription, notification, key_file, subject, remaining)
        except WebPushException as error:
            status = error.response.status_code if error.response is not None else None
            if status in (404, 410):
                WebPushSubscription.query.filter_by(
                    session_digest=subscription.session_digest,
                    endpoint_digest=subscription.endpoint_digest,
                    p256dh=subscription.p256dh,
                    auth=subscription.auth,
                ).delete(synchronize_session=False)
            elif status is None or status == 429 or status >= 500:
                retry = True
            else:
                current_app.logger.warning("Web Push provider rejected a notification with HTTP %s", status)
        except OSError:
            retry = True
        except (VapidException, ValueError):
            current_app.logger.warning("Web Push signing or encryption configuration rejected a notification")
    db.session.commit()
    if retry:
        # Exclude provider exceptions because they can include the subscription URL and keys.
        raise RuntimeError("Web Push delivery failed transiently")


def _send(subscription, notification, key_file, subject, ttl):
    from pywebpush import webpush
    from requests import Session

    class PushSession(Session):
        def post(self, url, **kwargs):
            return super().post(url, **{**kwargs, "allow_redirects": False})

    with PushSession() as transport:
        webpush(
            subscription_info={
                "endpoint": subscription.endpoint,
                "keys": {"p256dh": subscription.p256dh, "auth": subscription.auth},
            },
            data=json.dumps(notification, separators=(",", ":")),
            vapid_private_key=key_file,
            vapid_claims={"sub": subject},
            ttl=ttl,
            timeout=5,
            requests_session=transport,
        )
