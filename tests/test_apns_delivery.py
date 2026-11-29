import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat
from flask import Flask
from flask_jwt_extended import JWTManager, create_access_token

from app.db import db
from app.models.user_model import User
from app.routes.notification_routes import notification_bp
from app.services import apns_service, async_task_service, push_notification_service


class ApnsDeliveryTest(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config.update(
            SQLALCHEMY_DATABASE_URI="sqlite://",
            JWT_SECRET_KEY="test-apns-only-fixture-signing-key",
        )
        JWTManager(app)
        db.init_app(app)
        app.register_blueprint(notification_bp, url_prefix="/api/notifications")
        context = app.app_context()
        context.push()
        self.addCleanup(context.pop)
        db.create_all()
        self.client = app.test_client()
        for account in ("alice", "bob"):
            db.session.add(User(username=account, password_hash="unused", public_key="fixture"))
        db.session.commit()
        self.installation = str(uuid4())
        self.token = "ab" * 32
        self.route = f"/api/notifications/apns/{self.installation}"

    def headers(self, account):
        return {"Authorization": "Bearer " + create_access_token(identity=account)}

    def test_authenticated_registration_replaces_previous_account_and_revocation_checks_account(self):
        self.assertEqual(self.client.put(self.route, json={"deviceToken": self.token}).status_code, 401)
        self.assertEqual(self.client.put(
            self.route, headers=self.headers("alice"), json={"deviceToken": "invalid"},
        ).status_code, 400)
        for account in ("alice", "bob"):
            self.assertEqual(self.client.put(
                self.route, headers=self.headers(account), json={"deviceToken": self.token},
            ).status_code, 204)
        self.assertEqual(apns_service.ApnsRegistration.query.one().account, "bob")
        self.assertEqual(self.client.delete(self.route, headers=self.headers("alice")).status_code, 204)
        self.assertEqual(apns_service.ApnsRegistration.query.count(), 1)
        self.assertEqual(self.client.delete(self.route, headers=self.headers("bob")).status_code, 204)
        self.assertEqual(apns_service.ApnsRegistration.query.count(), 0)

    def test_worker_sends_generic_alert_with_signed_provider_token_and_cleans_up_invalid_device(self):
        apns_service.register(self.installation, "alice", self.token)
        apns_service.register(str(uuid4()), "bob", "cd" * 32)
        signing_key = ec.generate_private_key(ec.SECP256R1())
        with tempfile.TemporaryDirectory() as directory:
            key_path = Path(directory) / "fixture.p8"
            key_path.write_bytes(signing_key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()))
            settings = {
                "APNS_ENVIRONMENT": "sandbox", "APNS_TOPIC": "com.sec.message.ios",
                "APNS_TEAM_ID": "TEAM", "APNS_KEY_ID": "KEY",
                "APNS_PRIVATE_KEY_FILE": str(key_path),
            }
            with patch.dict(os.environ, settings), patch.object(async_task_service, "enqueue_task") as enqueue:
                push_notification_service.enqueue_notification("alice", "private", "event", sender="bob")
                task = enqueue.call_args.kwargs
                self.assertEqual(task["task_type"], async_task_service.TASK_TYPE_APNS)
            notification = task["payload"]["notification"]

            def accept(request):
                self.assertEqual(str(request.url), "https://api.sandbox.push.apple.com/3/device/" + self.token)
                self.assertEqual(request.headers["apns-push-type"], "alert")
                self.assertEqual(request.headers["apns-topic"], "com.sec.message.ios")
                provider_token = request.headers["authorization"].removeprefix("bearer ")
                claims = jwt.decode(provider_token, signing_key.public_key(), algorithms=["ES256"])
                self.assertEqual(claims["iss"], "TEAM")
                self.assertGreaterEqual(claims["iat"], int(time.time()) - 1800)
                self.assertEqual(json.loads(request.content), {
                    "aps": {"alert": {"title": "SecMessage", "body": "You have a new message."}},
                    "destination": notification,
                })
                return httpx.Response(410)

            transport = httpx.Client(
                transport=httpx.MockTransport(accept), base_url="https://api.sandbox.push.apple.com",
            )
            with patch.dict(os.environ, settings), patch.object(
                apns_service.httpx, "Client", return_value=transport,
            ) as client:
                async_task_service._process_task(task)
                self.assertTrue(client.call_args.kwargs["http2"])
        self.assertEqual(apns_service.ApnsRegistration.query.one().account, "bob")
