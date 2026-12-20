import base64
from datetime import datetime
import json
import os
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from flask import Flask, request
from flask_socketio import SocketIO
from app.browser_socket import BROWSER_SOCKET_USERNAME, install_browser_socket_middleware
from flask_jwt_extended import JWTManager, create_access_token

from app.db import db
from app.routes.auth_routes import auth_bp
from app.routes.activity_notification_routes import activity_notification_bp
from app.routes.contact_routes import contact_bp
from app.routes.message_routes import message_bp
from app.routes.notification_routes import notification_bp
from app.routes.playlist_routes import playlist_bp
from app.routes.post_routes import post_bp
from app.routes.story_routes import story_bp
from app.routes.web_session import COOKIE_NAME, WebPushSubscription, WebSession, _digest


class WebSessionTest(unittest.TestCase):
    origin = "https://secmessage.example"
    path = "/api/auth/web-session"

    def setUp(self):
        app = Flask(__name__)
        app.config.update(SQLALCHEMY_DATABASE_URI="sqlite://", JWT_SECRET_KEY="test-signing-key-for-web-session-fixtures")
        JWTManager(app)
        db.init_app(app)
        app.register_blueprint(auth_bp, url_prefix="/api/auth")
        app.register_blueprint(notification_bp, url_prefix="/api/notifications")
        app.register_blueprint(activity_notification_bp, url_prefix="/api/activity-notifications")
        app.register_blueprint(message_bp, url_prefix="/api/messages")
        app.register_blueprint(contact_bp, url_prefix="/api/contacts")
        for blueprint in (playlist_bp, post_bp, story_bp):
            app.register_blueprint(blueprint, url_prefix="/api")
        self.context = app.app_context()
        self.context.push()
        self.addCleanup(self.context.pop)
        db.create_all()
        self.client = app.test_client()
        env = patch.dict(os.environ, {"WEB_SESSION_ORIGIN": self.origin})
        env.start()
        self.addCleanup(env.stop)

    def sign_in(self, origin=None):
        return self.client.post(
            self.path, base_url=self.origin, headers={"Origin": origin or self.origin},
            json={"username": "mina", "password": "fixture"},
        )

    def test_cookie_is_opaque_and_logout_revokes_session(self):
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user):
            response = self.sign_in()
            self.assertEqual(response.json, {"username": "mina"})
            attributes = response.headers["Set-Cookie"]
            for attribute in ("Secure", "HttpOnly", "SameSite=Lax", "Path=/"):
                self.assertIn(attribute, attributes)
            self.assertNotIn("Domain=", attributes)
            self.assertEqual(response.headers["Cache-Control"], "no-store")
            cookie = self.client.get_cookie(COOKIE_NAME, domain="secmessage.example")
            self.assertNotEqual(WebSession.query.one().digest, cookie.value)
            self.assertEqual(self.client.get(self.path, base_url=self.origin).json["username"], "mina")
            self.client.delete(self.path, base_url=self.origin, headers={"Origin": self.origin})
            self.assertEqual(WebSession.query.count(), 0)

    def test_rejects_cross_origin_and_invalid_credentials(self):
        self.assertEqual(self.sign_in("https://other.example").status_code, 403)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", side_effect=ValueError("Invalid credentials")):
            self.assertEqual(self.sign_in().status_code, 401)

    def test_expired_session_does_not_restore(self):
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina")):
            self.assertEqual(self.sign_in().status_code, 200)
        WebSession.query.one().expires_at = int(time.time()) - 1
        db.session.commit()
        self.assertIsNone(self.client.get(self.path, base_url=self.origin).json["username"])


    def push_fixture(self):
        def encode(value):
            return base64.urlsafe_b64encode(value).decode().rstrip("=")

        public_key = encode(ec.generate_private_key(ec.SECP256R1()).public_key().public_bytes(
            Encoding.X962, PublicFormat.UncompressedPoint,
        ))
        env = patch.dict(os.environ, {
            "WEB_PUSH_VAPID_PUBLIC_KEY": public_key,
            "WEB_PUSH_VAPID_PRIVATE_KEY_FILE": "/fixture/vapid.pem",
            "WEB_PUSH_VAPID_SUBJECT": "mailto:fixture@example.test",
        })
        env.start()
        self.addCleanup(env.stop)
        return public_key, {
            "endpoint": "https://fcm.googleapis.com/wp/fixture-token",
            "keys": {"p256dh": public_key, "auth": encode(bytes(16))},
        }

    def test_web_push_is_bound_to_browser_session_and_removed_on_logout(self):
        path = "/api/notifications/web-push"
        push_key, subscription = self.push_fixture()
        headers = {"Origin": self.origin, "X-Dino-Expected-Account": "mina"}
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user):
            self.assertEqual(self.client.get(path, base_url=self.origin).status_code, 401)
            self.assertEqual(self.sign_in().status_code, 200)
            config = self.client.get(path, base_url=self.origin)
            self.assertEqual(config.json, {"account": "mina", "registered": False, "publicKey": push_key})
            self.assertEqual(config.headers["Cache-Control"], "no-store")
            for _ in range(2):
                response = self.client.put(path, base_url=self.origin, headers=headers, json=subscription)
                self.assertEqual(response.json, {"registered": True})
            self.assertEqual(WebPushSubscription.query.one().session_digest, WebSession.query.one().digest)
            self.client.delete(self.path, base_url=self.origin, headers={"Origin": self.origin})
            self.assertEqual(WebPushSubscription.query.count(), 0)
            self.assertEqual(self.client.get(path, base_url=self.origin).status_code, 401)

    def test_web_push_rejects_invalid_subscriptions_and_foreign_session_writes(self):
        path = "/api/notifications/web-push"
        _, subscription = self.push_fixture()
        headers = {"Origin": self.origin, "X-Dino-Expected-Account": "mina"}
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user):
            self.assertEqual(self.sign_in().status_code, 200)
            for invalid, status in (
                ({"Origin": "https://other.example"}, 403),
                ({"X-Dino-Expected-Account": "other"}, 403),
                ({"X-Dino-Expected-Account": ""}, 403),
            ):
                self.assertEqual(self.client.put(
                    path, base_url=self.origin, headers={**headers, **invalid}, json=subscription,
                ).status_code, status)
            for invalid in (
                {**subscription, "endpoint": "https://fcm.googleapis.com.other.example/wp/item"},
                {**subscription, "keys": {**subscription["keys"], "auth": "abc"}},
            ):
                self.assertEqual(self.client.put(
                    path, base_url=self.origin, headers=headers, json=invalid,
                ).status_code, 400)
            self.assertEqual(WebPushSubscription.query.count(), 0)
            self.assertEqual(self.client.put(
                path, base_url=self.origin, headers=headers, json=subscription,
            ).status_code, 200)
            other = self.context.app.test_client()
            self.assertEqual(other.post(
                self.path, base_url=self.origin, headers={"Origin": self.origin},
                json={"username": "mina", "password": "fixture"},
            ).status_code, 200)
            self.assertEqual(other.put(
                path, base_url=self.origin, headers=headers, json=subscription,
            ).status_code, 409)
            self.assertEqual(other.delete(path, base_url=self.origin, headers=headers).status_code, 200)
            self.assertEqual(WebPushSubscription.query.count(), 1)
            self.assertEqual(self.sign_in().status_code, 200)
            self.assertEqual(WebPushSubscription.query.count(), 0)

    def test_account_keys_require_session_origin_and_password(self):
        path = self.path + "/keys"
        unauthenticated = self.client.get(path, base_url=self.origin)
        self.assertEqual(unauthenticated.status_code, 401)
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user):
            self.assertEqual(self.sign_in().status_code, 200)
        with patch("app.routes.web_session.user_repository.get_by_username", return_value=user), \
                patch("app.routes.auth_routes.auth_service.get_key_status", return_value={"username": "mina", "public_key": "current"}), \
                patch("app.routes.auth_routes.auth_service.rotate_public_key", return_value={"username": "mina", "group_ids": [], "notify_usernames": []}) as rotate, \
                patch("app.routes.auth_routes.socketio.emit") as publish, \
                patch("app.routes.auth_routes.auth_service.authenticate_user_credentials") as authenticate:
            read = self.client.get(path, base_url=self.origin)
            self.assertEqual(read.json["public_key"], "current")
            self.assertEqual(read.headers["Cache-Control"], "no-store")
            rejected = self.client.post(path, base_url=self.origin, headers={"Origin": "https://other.example"}, json={})
            self.assertEqual(rejected.status_code, 403)
            authenticate.side_effect = ValueError("Invalid credentials")
            rejected = self.client.post(path, base_url=self.origin, headers={"Origin": self.origin}, json={"password": "wrong"})
            self.assertEqual(rejected.status_code, 401)
            rotate.assert_not_called()
            authenticate.side_effect = None
            accepted = self.client.post(path, base_url=self.origin, headers={"Origin": self.origin}, json={"password": "fixture", "public_key": "replacement"})
            self.assertEqual(accepted.status_code, 200)
            rotate.assert_called_once_with(username="mina", public_key="replacement")
            publish.assert_called_once_with("account_public_key_updated", {"username": "mina"}, room="mina")

    def test_feature_routes_use_cookie_identity_and_require_origin_for_writes(self):
        base = "/api/activity-notifications"
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user), \
                patch("app.routes.activity_notification_routes.activity_notification_service.get_unread_count", return_value=2) as unread, \
                patch("app.routes.activity_notification_routes.activity_notification_service.mark_notifications_read", return_value=2) as mark:
            self.assertEqual(self.sign_in().status_code, 200)
            read = self.client.get(base + "/unread-count", base_url=self.origin)
            self.assertEqual(read.json, {"unread_count": 2})
            self.assertEqual(read.headers["Cache-Control"], "no-store")
            unread.assert_called_once_with("mina")

            for headers in ({}, {"Origin": "https://other.example"}):
                with self.subTest(headers=headers):
                    rejected = self.client.post(base + "/mark-read", base_url=self.origin, headers=headers, json={})
                    self.assertEqual(rejected.status_code, 403)
            mark.assert_not_called()

            accepted = self.client.post(
                base + "/mark-read", base_url=self.origin, headers={"Origin": self.origin},
                json={"notification_ids": [1, 2]},
            )
            self.assertEqual(accepted.json, {"updated": 2})
            mark.assert_called_once_with("mina", [1, 2])

            token = create_access_token(identity="native-user")
            accepted = self.client.post(
                base + "/mark-read", base_url=self.origin, headers={"Authorization": f"Bearer {token}"}, json={},
            )
            self.assertEqual(accepted.status_code, 200)
            mark.assert_called_with("native-user", None)

    def test_feature_routes_reject_expired_and_revoked_cookies(self):
        paths = ("/api/activity-notifications/unread-count", "/api/messages/inbox")
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user):
            self.assertEqual(self.sign_in().status_code, 200)
            WebSession.query.one().expires_at = int(time.time()) - 1
            db.session.commit()
            for path in paths:
                self.assertEqual(self.client.get(path, base_url=self.origin).status_code, 401)

            self.assertEqual(self.sign_in().status_code, 200)
            cookie = self.client.get_cookie(COOKIE_NAME, domain="secmessage.example")
            self.client.delete(self.path, base_url=self.origin, headers={"Origin": self.origin})
            self.client.set_cookie(COOKIE_NAME, cookie.value, domain="secmessage.example")
            for path in paths:
                self.assertEqual(self.client.get(path, base_url=self.origin).status_code, 401)

    def test_messaging_inbox_preserves_bearer_and_checks_cookie_write_origin(self):
        path = "/api/messages/inbox"
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user), \
                patch("app.routes.message_routes.message_service.peek_messages", return_value=[]) as peek, \
                patch("app.routes.message_routes.message_service.receive_messages", return_value=[]) as consume:
            self.assertEqual(self.sign_in().status_code, 200)
            read = self.client.get(path, base_url=self.origin)
            self.assertEqual(read.json, {"messages": []})
            self.assertEqual(read.headers["Cache-Control"], "no-store")
            peek.assert_called_once_with("mina")

            consume_path = path + "?consume=true"
            self.assertEqual(self.client.get(consume_path, base_url=self.origin).status_code, 403)
            consume.assert_not_called()
            accepted = self.client.get(consume_path, base_url=self.origin, headers={"Origin": self.origin})
            self.assertEqual(accepted.status_code, 200)
            consume.assert_called_once_with("mina")

            token = create_access_token(identity="native-user")
            accepted = self.client.get(
                consume_path, base_url=self.origin, headers={"Authorization": f"Bearer {token}"},
            )
            self.assertEqual(accepted.status_code, 200)
            consume.assert_called_with("native-user")

    def test_browser_can_load_its_paginated_inbox_contacts(self):
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        payload = {"contacts": [], "page": 2, "limit": 20, "total": 0}
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user), \
                patch("app.routes.contact_routes.contact_service.get_contacts_with_message_status",
                      return_value=payload) as contacts:
            self.assertEqual(self.sign_in().status_code, 200)
            response = self.client.get("/api/contacts?detailed=true&page=2", base_url=self.origin)
            self.assertEqual(response.json, payload)
            self.assertEqual(response.headers["Cache-Control"], "no-store")
            contacts.assert_called_once_with("mina", page=2, limit=20)
            with patch("app.routes.contact_routes.contact_service.get_contacts_delta",
                       return_value={"contacts": []}) as delta:
                response = self.client.get("/api/contacts/delta?user=bob", base_url=self.origin)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.headers["Cache-Control"], "no-store")
                delta.assert_called_once_with("mina", ["bob"])

    def test_browser_cookie_and_open_poll_reject_recreated_account(self):
        app = self.context.app
        socket = SocketIO(app, async_mode="threading", cors_allowed_origins=[self.origin])
        install_browser_socket_middleware(app, socket.server)
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina")
        endpoint = "/socket.io/?EIO=4&transport=polling&web_session=1"
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user):
            self.assertEqual(self.sign_in().status_code, 200)
            handshake = self.client.get(endpoint, base_url=self.origin, headers={"Origin": self.origin})
            sid = json.loads(handshake.get_data(as_text=True)[1:])["sid"]
            user.id += 1
            self.assertIsNone(self.client.get(self.path, base_url=self.origin).json["username"])
            for url in (endpoint, endpoint + "&sid=" + sid):
                self.assertEqual(self.client.get(url, base_url=self.origin, headers={"Origin": self.origin}).status_code, 401)
            self.assertEqual(self.sign_in().status_code, 200)
            self.assertEqual(self.client.get(endpoint, base_url=self.origin, headers={"Origin": self.origin}).status_code, 200)

    def test_browser_socket_polls_only_with_the_session_that_connected(self):
        app = self.context.app
        socket = SocketIO(app, async_mode="threading", cors_allowed_origins=[self.origin])
        install_browser_socket_middleware(app, socket.server)

        @socket.on("connect")
        def on_connect(_auth):
            socket.emit("identity", request.environ[BROWSER_SOCKET_USERNAME], to=request.sid)

        endpoint = "/socket.io/?EIO=4&transport=polling&web_session=1"
        get_headers = {"Sec-Fetch-Site": "same-origin"}
        post_headers = {"Origin": self.origin}
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user):
            self.assertEqual(self.client.get(endpoint, base_url=self.origin, headers=get_headers).status_code, 401)
            self.assertEqual(self.sign_in().status_code, 200)
            rejected = self.client.get(endpoint, base_url=self.origin, headers={"Origin": "https://other.example"})
            self.assertEqual(rejected.status_code, 403)
            handshake = self.client.get(endpoint, base_url=self.origin, headers=get_headers)
            self.assertEqual(handshake.status_code, 200)
            self.assertEqual(handshake.headers["Cache-Control"], "no-store")
            sid = json.loads(handshake.get_data(as_text=True)[1:])["sid"]
            connected = endpoint + "&sid=" + sid
            self.assertEqual(self.client.post(connected, base_url=self.origin, data="40{}").status_code, 403)
            self.assertEqual(
                self.client.post(connected, base_url=self.origin, data="40{}", headers=post_headers).status_code, 200,
            )
            received = self.client.get(connected, base_url=self.origin, headers=get_headers)
            self.assertIn('42["identity","mina"]', received.get_data(as_text=True))

            self.assertEqual(self.sign_in().status_code, 200)
            # A new session for the same account cannot continue an existing socket.
            self.assertEqual(self.client.get(connected, base_url=self.origin, headers=get_headers).status_code, 401)

            current_cookie = self.client.get_cookie(COOKIE_NAME, domain="secmessage.example")
            # Use a fresh socket to test both expiry and explicit revocation.
            handshake = self.client.get(endpoint, base_url=self.origin, headers=get_headers)
            sid = json.loads(handshake.get_data(as_text=True)[1:])["sid"]
            connected = endpoint + "&sid=" + sid
            row = db.session.get(WebSession, _digest(current_cookie.value))
            row.expires_at = int(time.time()) - 1
            db.session.commit()
            self.assertEqual(self.client.get(connected, base_url=self.origin, headers=get_headers).status_code, 401)
            row.expires_at = int(time.time()) + 3600
            db.session.commit()
            self.assertEqual(self.client.delete(self.path, base_url=self.origin, headers=post_headers).status_code, 200)
            self.client.set_cookie(COOKIE_NAME, current_cookie.value, domain="secmessage.example")
            self.assertEqual(self.client.post(connected, base_url=self.origin, headers=post_headers, data="40{}").status_code, 401)

    def test_browser_message_upload_rejects_a_changed_account(self):
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user), \
                patch("app.routes.message_routes.run_media_submission") as upload:
            self.assertEqual(self.sign_in().status_code, 200)
            response = self.client.post(
                "/api/messages/attachments", base_url=self.origin,
                headers={"Origin": self.origin, "X-Dino-Expected-Account": "other"},
            )
            self.assertEqual(response.status_code, 403)
            upload.assert_not_called()

    def test_media_routes_use_browser_identity_and_protect_writes(self):
        user = SimpleNamespace(id=1, created_at=datetime(2020, 1, 1), username="mina", is_suspended=False)
        with patch("app.routes.web_session.auth_service.authenticate_user_credentials", return_value=user), \
                patch("app.routes.web_session.user_repository.get_by_username", return_value=user), \
                patch("app.routes.story_routes.get_story_feed", return_value={"user_stories": []}) as stories, \
                patch("app.routes.playlist_routes.playlist_service.get_tracks_by_username", return_value={}) as playlist, \
                patch("app.routes.post_routes.create_post_with_media", return_value={"post_id": 1}) as create_post:
            self.assertEqual(self.sign_in().status_code, 200)
            self.assertEqual(self.client.get("/api/story/feed", base_url=self.origin).status_code, 200)
            self.assertEqual(self.client.get("/api/playlists/tracks", base_url=self.origin).status_code, 200)
            stories.assert_called_once_with(username="mina")
            self.assertEqual(playlist.call_args.kwargs["username"], "mina")

            for headers in ({}, {"Origin": self.origin, "X-Dino-Expected-Account": "other"}):
                response = self.client.post("/api/posts", base_url=self.origin, headers=headers, json={"text": "Fixture"})
                self.assertEqual(response.status_code, 403)
            create_post.assert_not_called()

            response = self.client.post(
                "/api/posts", base_url=self.origin,
                headers={"Origin": self.origin, "X-Dino-Expected-Account": "mina"}, json={"text": "Fixture"},
            )
            self.assertEqual(response.status_code, 201)
            self.assertEqual(create_post.call_args.args[0], "mina")

    def test_native_attachment_replay_rejects_a_mismatched_account(self):
        from app.models.user_model import User
        from app.services.policy_service import messaging_account
        owner = User(username="mina", password_hash="disabled", public_key="fixture")
        db.session.add(owner)
        db.session.commit()
        bound = create_access_token(identity="mina", additional_claims={"messaging_account": messaging_account(owner)})
        token = create_access_token(identity="mina")
        authorization = {"Authorization": f"Bearer {token}"}
        with patch("app.routes.message_routes.run_media_submission", return_value=("", 201)) as upload:
            path = "/api/messages/attachments"
            unauthorized = self.client.post(
                path, base_url=self.origin,
                headers={**authorization, "X-Dino-Expected-Account": "other"},
            )
            self.assertEqual(unauthorized.status_code, 403)
            upload.assert_not_called()
            accepted = self.client.post(
                path, base_url=self.origin,
                headers={**authorization, "X-Dino-Expected-Account": "mina"},
            )
            self.assertEqual(accepted.status_code, 201)
            upload.assert_called_once()
            owner.created_at = datetime(2030, 1, 1)
            db.session.commit()
            replaced = self.client.post(path, base_url=self.origin, headers={
                "Authorization": f"Bearer {bound}", "X-Dino-Expected-Account": "mina",
            })
            self.assertEqual(replaced.status_code, 403)
            upload.assert_called_once()
