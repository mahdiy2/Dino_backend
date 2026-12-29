import os
import unittest
from datetime import datetime
from unittest.mock import patch
from uuid import uuid4

from flask import Flask
from flask_jwt_extended import JWTManager, create_access_token

from app.db import db
from app.models.admin_model import AdminUser
from app.models.user_model import User
from app.routes.admin_routes import admin_bp
from app.routes.notification_routes import notification_bp
from app.services import fcm


@patch.dict(os.environ, FCM_ENABLED="1")
class AndroidDelivery(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config.update(SQLALCHEMY_DATABASE_URI="sqlite://", JWT_SECRET_KEY="x"*40)
        JWTManager(app)
        db.init_app(app)
        app.register_blueprint(notification_bp)
        app.register_blueprint(admin_bp, url_prefix="/admin")
        context = app.app_context()
        context.push()
        self.addCleanup(context.pop)
        db.create_all()
        self.client = app.test_client()
        for name in ("alice", "bob"):
            db.session.add(User(username=name, password_hash="unused", public_key="fixture"))
        db.session.flush()
        db.session.add(AdminUser(user_id=1))
        db.session.commit()
        self.route = "/fcm/"+str(uuid4())
        self.admin = "/admin/api/announcements"
        self.data = dict(id=str(uuid4()), title="Hello", body="Prize", users=["bob"])

    def headers(self, name):
        return {"Authorization": "Bearer "+create_access_token(identity=name)}

    def register(self, name):
        response = self.client.put(self.route, json={"deviceToken":"b"*100}, headers=self.headers(name))
        self.assertEqual(response.status_code, 204)

    def test_transfer(self):
        self.register("alice")
        self.register("bob")
        self.client.delete(self.route, headers=self.headers("alice"))
        self.assertEqual(fcm.Device.query.one().user_id, 2)

    def test_targeted_retry(self):
        self.register("bob")
        self.assertEqual(self.client.post(self.admin, json=self.data, headers=self.headers("bob")).status_code, 403)
        for expected in [202, 200]:
            result = self.client.post(self.admin, json=self.data, headers=self.headers("alice"))
            self.assertEqual(result.status_code, expected)
        self.assertTrue(fcm.expand())
        self.assertEqual(fcm.ActivityNotification.query.one().recipient_id, 2)
        with patch.object(fcm, "send", side_effect=[TimeoutError(), None]) as send:
            fcm.process()
            job = fcm.Delivery.query.one()
            self.assertIsNotNone(job.due)
            job.due = datetime.utcnow()
            db.session.commit()
            fcm.process()
            self.assertEqual(job.status, "accepted")
            self.assertFalse(send.call_args.args[1][2])
            self.assertFalse(fcm.process())
        self.assertEqual(self.client.get(self.admin, headers=self.headers("alice")).json[0]["devices"]["accepted"], 1)

    def test_public_and_stale_device(self):
        self.register("bob")
        self.data.update(everyone=True)
        self.client.post(self.admin, json=self.data, headers=self.headers("alice"))
        fcm.expand()
        self.assertEqual(fcm.ActivityNotification.query.count(), 2)
        self.register("alice")
        with patch.object(fcm, "send") as send:
            fcm.process()
            send.assert_not_called()

    def test_chat_dedupe_and_preview_limit(self):
        self.register("bob")
        for mid in ("one", "two"):
            msg = fcm.PrivateMessage(message_id=mid, sender_username="alice",
                recipient_username="bob", encrypted_message="cipher", encrypted_key="wrapped")
            db.session.add(msg)
            db.session.flush()
            for _ in range(2):
                fcm.chat(mid, msg.timestamp, ["bob"])
        db.session.commit()
        self.assertEqual(fcm.Delivery.query.count(), 2)
        user = db.session.get(User, 2)
        job = fcm.Delivery.query.filter_by(ref="m:two").one()
        data, high, public = fcm.payload(job, user)
        self.assertEqual(data["count"], "2")
        self.assertEqual(data["ciphertext"], "cipher")
        self.assertTrue(high)
        self.assertFalse(public)
        msg.encrypted_message = "a"*4000
        self.assertNotIn("ciphertext", fcm.payload(job, user)[0])
        msg.deleted_for_everyone = True
        self.assertIsNone(fcm.payload(job, user))

    def test_sdk_message(self):
        from datetime import timedelta
        from firebase_admin import messaging
        with patch("firebase_admin.get_app"), patch.object(messaging, "send") as send:
            fcm.send("device", (dict(title="Hi", body="Test", event_id="12"), False, True), timedelta(seconds=60))
            serialized = str(send.call_args.args[0])
            self.assertIn("announcements", serialized)
            self.assertIn("60s", serialized)

    def test_receipt_owner(self):
        self.register("bob")
        self.client.post(self.admin, json=self.data, headers=self.headers("alice"))
        fcm.expand()
        job = fcm.Delivery.query.one()
        endpoint = f"{self.route}/events/{job.id}/opened"
        self.client.post(endpoint, headers=self.headers("alice"))
        self.assertIsNone(job.opened)
        self.client.post(endpoint, headers=self.headers("bob"))
        self.assertIsNotNone(job.opened)

    @patch.dict(os.environ, APNS_OUTBOX_ENABLED="1", APNS_ENVIRONMENT="sandbox")
    def test_platform_selection_and_receipts(self):
        self.register("bob")
        installation = str(uuid4())
        path = "/apns/"+installation
        for env in ["invalid", "sandbox"]:
            result = self.client.put(path, headers=self.headers("bob"),
                json=dict(environment=env, deviceToken="ab"*32))
            self.assertEqual(result.status_code, 400 if env == "invalid" else 204)
        fcm.apple.register(str(uuid4()), "bob", "cd"*32, "production")
        for platform in ["android", "ios", "all"]:
            self.data.update(platform=platform, id=str(uuid4()))
            response = self.client.post(self.admin, json=self.data, headers=self.headers("alice"))
            self.assertEqual(response.status_code, 202)
            fcm.expand()
            self.assertEqual(fcm.Delivery.query.filter_by(campaign=self.data["id"]).count(), int(platform != "ios"))
            self.assertEqual(fcm.IosDelivery.query.filter_by(campaign=self.data["id"]).count(), int(platform != "android"))
        self.assertEqual(fcm.ActivityNotification.query.count(), 3)
        with patch.object(fcm.apple, "send_device", side_effect=[TimeoutError(), None]) as send:
            fcm.process(fcm.IosDelivery)
            retry = fcm.IosDelivery.query.filter_by(attempts=1).one()
            self.assertIsNotNone(retry.due)
            fcm.process(fcm.IosDelivery)
            self.assertEqual(send.call_count, 2)
        accepted = fcm.IosDelivery.query.filter_by(status="accepted").one()
        url = f"{path}/events/{accepted.id}/opened"
        self.client.post(url, headers=self.headers("bob"))
        self.assertIsNotNone(accepted.opened)
        self.assertIsNone(db.session.get(fcm.Delivery, accepted.id).opened)
        history = self.client.get(self.admin, headers=self.headers("alice")).json
        self.assertEqual(sum(row["ios"]["opened"] for row in history), 1)

    @patch.dict(os.environ, APNS_OUTBOX_ENABLED="1", APNS_ENVIRONMENT="sandbox")
    def test_ios_message_payload_and_expiry(self):
        import json
        fcm.apple.register(str(uuid4()), "bob", "ab"*32)
        msg = fcm.PrivateMessage(message_id="ios1", sender_username="alice",
            recipient_username="bob", encrypted_message="v2:cipher", encrypted_key="v2:wrapped")
        db.session.add(msg)
        db.session.flush()
        for _ in range(2):
            fcm.chat(msg.message_id, msg.timestamp, ["bob"])
        db.session.commit()
        job = fcm.IosDelivery.query.one()
        content = fcm.payload(job, db.session.get(User, 2))
        thread, raw = fcm.apple.alert(content)
        body = json.loads(raw)
        self.assertEqual(body["preview"]["wrapped"], "v2:wrapped")
        self.assertEqual(body["aps"]["mutable-content"], 1)
        self.assertNotIn("alice", str(body["aps"]))
        content[0].update(ciphertext="x"*5000, event_id="ios2")
        same, smaller = fcm.apple.alert(content)
        self.assertEqual(thread, same)
        self.assertNotIn("preview", json.loads(smaller))
        job.expires = datetime.utcnow()
        db.session.commit()
        with patch.object(fcm.apple, "send_device") as send:
            fcm.process(fcm.IosDelivery)
            send.assert_not_called()
        self.assertEqual(job.status, "expired")

    @patch.dict(os.environ, APNS_OUTBOX_ENABLED="1", APNS_ENVIRONMENT="sandbox")
    def test_invalid_apple_device_does_not_remove_android(self):
        self.register("bob")
        fcm.apple.register(str(uuid4()), "bob", "cd"*32)
        self.data.update(platform="all")
        self.client.post(self.admin, json=self.data, headers=self.headers("alice"))
        fcm.expand()
        with patch.object(fcm.apple, "send_device", side_effect=fcm.apple.InvalidDevice):
            fcm.process(fcm.IosDelivery)
        self.assertEqual(fcm.apple.ApnsRegistration.query.count(), 0)
        self.assertEqual(fcm.Device.query.count(), 1)
        self.assertIsNone(fcm.IosDelivery.query.one().due)
        self.assertEqual(fcm.Delivery.query.one().status, "queued")
