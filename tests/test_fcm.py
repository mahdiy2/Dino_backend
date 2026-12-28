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
