import base64
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import http_ece
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat, PublicFormat
from flask import Flask
from requests import Response

from app.db import db
from app.routes.web_session import WebPushSubscription, WebSession
from app.services import async_task_service, push_notification_service, web_push_service


def base64url(value):
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


class WebPushDeliveryTest(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite://"
        db.init_app(app)
        context = app.app_context()
        context.push()
        self.addCleanup(context.pop)
        db.create_all()

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        key_file = Path(directory.name) / "vapid.pem"
        vapid = ec.generate_private_key(ec.SECP256R1())
        key_file.write_bytes(vapid.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()))
        self.browser_key = ec.generate_private_key(ec.SECP256R1())
        self.auth = bytes(range(16))
        env = patch.dict(os.environ, {
            "WEB_PUSH_VAPID_PUBLIC_KEY": base64url(vapid.public_key().public_bytes(
                Encoding.X962, PublicFormat.UncompressedPoint,
            )),
            "WEB_PUSH_VAPID_PRIVATE_KEY_FILE": str(key_file),
            "WEB_PUSH_VAPID_SUBJECT": "mailto:fixture@example.test",
        })
        env.start()
        self.addCleanup(env.stop)
        users = patch(
            "app.services.push_notification_service.user_repository.get_by_username",
            return_value=SimpleNamespace(id=1, is_suspended=False),
        )
        users.start()
        self.addCleanup(users.stop)
        self.notification = {"account": "alice", "kind": "activity", "eventId": "34"}
        self.payload = {"notification": self.notification, "expires_at": int(time.time()) + 60}

    def subscribe(self, account, token, *, active=True):
        expires = int(time.time()) + (300 if active else -1)
        db.session.add(WebSession(digest=token, username=account, expires_at=expires))
        db.session.add(WebPushSubscription(
            session_digest=token, endpoint_digest=token, endpoint="https://fcm.googleapis.com/wp/" + token,
            p256dh=base64url(self.browser_key.public_key().public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)),
            auth=base64url(self.auth),
        ))
        db.session.commit()

    def test_queues_during_message_processing_and_encrypts_only_active_account_delivery(self):
        self.subscribe("alice", "active")
        self.subscribe("alice", "expired", active=False)
        self.subscribe("other", "other")
        with patch.object(async_task_service, "enqueue_task") as enqueue:
            web_push_service.enqueue_notification("alice", "activity", 34)
            queued = enqueue.call_args.kwargs
            self.assertEqual(queued["task_type"], async_task_service.TASK_TYPE_WEB_PUSH)
            self.assertEqual(queued["payload"]["notification"], self.notification)

        response = Response()
        response.status_code = 201
        with patch("requests.Session.post", return_value=response) as post:
            async_task_service._process_task(queued)
        post.assert_called_once()
        self.assertEqual(post.call_args.args[0], "https://fcm.googleapis.com/wp/active")
        options = post.call_args.kwargs
        self.assertFalse(options["allow_redirects"])
        self.assertIn("vapid ", options["headers"]["authorization"])
        decrypted = http_ece.decrypt(options["data"], private_key=self.browser_key, auth_secret=self.auth)
        self.assertEqual(json.loads(decrypted), self.notification)

    def test_removes_expired_provider_subscription_and_retries_transient_failures(self):
        self.subscribe("alice", "revoked")
        response = Response()
        with patch("requests.Session.post", return_value=response):
            response.status_code = 429
            with self.assertRaisesRegex(RuntimeError, "^Web Push delivery failed transiently$"):
                web_push_service.process_notification_task(self.payload)
            self.assertEqual(WebPushSubscription.query.count(), 1)
            response.status_code = 410
            web_push_service.process_notification_task(self.payload)
        self.assertEqual(WebPushSubscription.query.count(), 0)

    def test_skips_expired_events_and_removed_group_recipients(self):
        self.subscribe("alice", "active")
        with patch("requests.Session.post") as post:
            web_push_service.process_notification_task({**self.payload, "expires_at": 0})
            with patch.object(push_notification_service.group_repository, "get_group_member_usernames", return_value=[]):
                web_push_service.process_notification_task({
                    **self.payload, "notification": {**self.notification, "kind": "group", "groupId": 2},
                })
            post.assert_not_called()
