import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from tests.fake_redis import FakeRedis


class TestSocketMessageFlow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        db_fd, cls.db_path = tempfile.mkstemp(suffix=".db")
        os.close(db_fd)
        os.environ["DATABASE_URL"] = f"sqlite:///{cls.db_path}"
        os.environ["JWT_SECRET_KEY"] = "test-secret"

        from app import create_app
        from app.db import db
        from app.extensions.extensions import socketio
        from app.services import auth_service, message_service, notification_service
        from app.repositories import message_repository
        from app.extensions import redis_client as redis_module
        import app.routes.contact_routes as contact_routes
        import app.socket_events as socket_events

        socket_events._registered = False
        if hasattr(socket_events, "_presence_state_lock"):
            with socket_events._presence_state_lock:
                socket_events._user_sids.clear()
                socket_events._sid_group_rooms.clear()
        else:
            socket_events._user_sids.clear()
            socket_events._sid_group_rooms.clear()

        cls.app = create_app()
        cls.db = db
        cls.socketio = socketio
        cls.auth_service = auth_service
        cls.message_service = message_service
        cls.socket_events = socket_events

        cls.fake_redis = FakeRedis()
        cls.redis_patches = [
            patch.object(message_repository, "redis_client", cls.fake_redis),
            patch.object(notification_service, "redis_client", cls.fake_redis),
            patch.object(redis_module, "redis_client", cls.fake_redis),
            patch.object(contact_routes, "r", cls.fake_redis),
        ]
        for patcher in cls.redis_patches:
            patcher.start()

        with cls.app.app_context():
            cls.db.drop_all()
            cls.db.create_all()
            for username in ("alice", "bob", "carol"):
                private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
                public_key = private_key.public_key().public_bytes(
                    serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
                ).decode("ascii")
                cls.auth_service.register(username, "pass123", public_key)
            cls.alice_token = cls.auth_service.login("alice", "pass123")["access_token"]
            cls.bob_token = cls.auth_service.login("bob", "pass123")["access_token"]
            cls.carol_token = cls.auth_service.login("carol", "pass123")["access_token"]

    @classmethod
    def tearDownClass(cls):
        for patcher in cls.redis_patches:
            patcher.stop()

        if os.path.exists(cls.db_path):
            os.remove(cls.db_path)

    def setUp(self):
        self.fake_redis.clear()
        if hasattr(self.socket_events, "_presence_state_lock"):
            with self.socket_events._presence_state_lock:
                self.socket_events._user_sids.clear()
                self.socket_events._sid_group_rooms.clear()
        else:
            self.socket_events._user_sids.clear()
            self.socket_events._sid_group_rooms.clear()
        self._client_message_counter = 0
        with self.app.app_context():
            from app.models.block_model import Block
            from app.models.chat_message_model import (
                GroupMessage,
                GroupMessageKeyRecipient,
                MessageDispatch,
                MessagePush,
                GroupMessageRecipient,
                GroupMessageUserDelete,
                MessageReaction,
                PrivateMessage,
                PrivateMessageUserDelete,
            )
            from app.models.group_model import Group, GroupMember

            self.db.session.query(MessagePush).delete()
            self.db.session.query(MessageDispatch).delete()
            self.db.session.query(MessageReaction).delete()
            self.db.session.query(GroupMessageUserDelete).delete()
            self.db.session.query(PrivateMessageUserDelete).delete()
            self.db.session.query(GroupMessageRecipient).delete()
            self.db.session.query(GroupMessageKeyRecipient).delete()
            self.db.session.query(GroupMessage).delete()
            self.db.session.query(PrivateMessage).delete()
            self.db.session.query(GroupMember).delete()
            self.db.session.query(Group).delete()
            self.db.session.query(Block).delete()
            self.db.session.commit()
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            if client.is_connected():
                client.disconnect()
        if hasattr(self.socket_events, "_presence_state_lock"):
            with self.socket_events._presence_state_lock:
                self.socket_events._user_sids.clear()
                self.socket_events._sid_group_rooms.clear()
        else:
            self.socket_events._user_sids.clear()
            self.socket_events._sid_group_rooms.clear()

    def _connect(self, token):
        client = self.socketio.test_client(
            self.app,
            flask_test_client=self.app.test_client(),
            auth={"token": token},
        )
        self.clients.append(client)
        self.assertTrue(client.is_connected())
        return client

    def _auth_headers(self, token):
        return {"Authorization": f"Bearer {token}"}

    def _next_client_message_id(self, prefix):
        self._client_message_counter += 1
        return f"{prefix}-{self._client_message_counter}"

    def _emit_private_message(self, client, payload):
        request_payload = dict(payload)
        request_payload.setdefault(
            "client_message_id",
            self._next_client_message_id("client-private"),
        )
        client.emit("send_message", request_payload)
        return request_payload

    def _emit_group_message(self, client, payload):
        request_payload = dict(payload)
        request_payload.setdefault(
            "client_message_id",
            self._next_client_message_id("client-group"),
        )
        client.emit("send_group_message", request_payload)
        return request_payload

    def _presence_token_key_for_user(self, username):
        if hasattr(self.socket_events, "_presence_state_lock"):
            with self.socket_events._presence_state_lock:
                user_sids = set(self.socket_events._user_sids.get(username, set()))
        else:
            user_sids = set(self.socket_events._user_sids.get(username, set()))
        self.assertTrue(user_sids)
        sid = next(iter(user_sids))
        token = self.socket_events._presence_connection_token(sid)
        return self.socket_events._presence_connection_token_key(token)

    def _create_group(self, name="group-alpha"):
        with self.app.app_context():
            from app.models.group_model import Group, GroupMember
            from app.models.user_model import User

            creator = User.query.filter_by(username="alice").first()
            member = User.query.filter_by(username="bob").first()
            self.assertIsNotNone(creator)
            self.assertIsNotNone(member)

            group = Group(name=name, creator_id=creator.id)
            self.db.session.add(group)
            self.db.session.flush()
            self.db.session.add(GroupMember(group_id=group.id, user_id=creator.id))
            self.db.session.add(GroupMember(group_id=group.id, user_id=member.id))
            self.db.session.commit()
            return group.id

    def _create_public_room(self, name="Public Room"):
        with self.app.app_context():
            from app.models.group_model import Group, GroupMember
            from app.models.user_model import User

            creator = User.query.filter_by(username="alice").first()
            member = User.query.filter_by(username="bob").first()
            self.assertIsNotNone(creator)
            self.assertIsNotNone(member)

            group = Group(
                name=name,
                creator_id=creator.id,
                room_key="global_public_room",
                is_public_room=True,
                message_ttl_seconds=1800,
            )
            self.db.session.add(group)
            self.db.session.flush()
            self.db.session.add(GroupMember(group_id=group.id, user_id=creator.id))
            self.db.session.add(GroupMember(group_id=group.id, user_id=member.id))
            self.db.session.commit()
            return group.id

    def test_messages_require_current_terms_when_enforced(self):
        client = self.socketio.test_client(self.app, auth={"token": self.alice_token})
        self.addCleanup(lambda: client.disconnect() if client.is_connected() else None)
        self.assertTrue(client.is_connected())
        client.get_received()
        with patch.dict(os.environ, {"TERMS_ENFORCEMENT_ENABLED": "true"}):
            for event in ("send_message", "send_group_message"):
                client.emit(event, {})
                received = client.get_received()
                self.assertTrue(any(item["name"] == "message_error" and
                                    item["args"][0].get("code") == "terms_required" for item in received))

    def test_public_room_group_send_allows_plaintext_without_encrypted_keys(self):
        group_id = self._create_public_room()
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        alice.emit("join_group", {"group_id": group_id})
        bob.emit("join_group", {"group_id": group_id})
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "hello public room",
                "type": "text",
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)

        new_group_events = [event for event in bob_events if event["name"] == "new_group_message"]
        self.assertEqual(len(new_group_events), 1)
        payload = new_group_events[0]["args"][0]
        self.assertEqual(payload.get("message"), "hello public room")
        self.assertEqual(payload.get("encryption_mode"), "none")
        self.assertIn("expires_at", payload)
        self.assertFalse(bool(payload.get("encrypted_key")))

    def test_pool_exhaustion_is_retryable_and_scoped(self):
        from sqlalchemy.exc import TimeoutError as PoolTimeout
        alice = self._connect(self.alice_token)
        alice.get_received()
        for event, destination in (("send_message", {"to": "bob"}), ("send_group_message", {"group_id": 1})):
            with patch("app.repositories.user_repository.get_by_username", side_effect=PoolTimeout()):
                alice.emit(event, dict(destination, client_message_id="op"))
            reply, = alice.get_received()
            self.assertEqual(reply["name"], "message_error")
            self.assertEqual(reply["args"][0], dict(destination, code="database_unavailable",
                             client_message_id="op", error="Retry with the same message ID"))

    def test_external_scheduler_sweeps_only_due_public_rows_without_timers(self):
        from app.services import public_room_message_expiry_service as expiry
        from app.models.chat_message_model import GroupMessage
        gid = self._create_public_room()
        alice = self._connect(self.alice_token)
        alice.emit("join_group", {"group_id": gid})
        with patch.dict(self.app.config, MESSAGING_EXTERNAL_SCHEDULER=True), \
                patch.object(expiry.threading, "Timer") as timer:
            for n in range(3):
                self._emit_group_message(alice, {"group_id": gid, "message": str(n), "type": "text"})
            timer.assert_not_called()
        with self.app.app_context():
            rows = GroupMessage.query.filter_by(group_id=gid).order_by(GroupMessage.id).all()
            self.assertEqual(len(rows), 3)
            rows[0].expires_at = datetime.utcnow() - timedelta(seconds=1)
            rows[1].expires_at = None
            rows[1].timestamp = datetime.utcnow() - timedelta(hours=1)
            self.db.session.commit()
            self.assertEqual(expiry.expire_due_batch(limit=1), 1)
            self.assertEqual(expiry.expire_due_batch(), 1)
            self.assertEqual(expiry.expire_due_batch(), 0)
            self.assertEqual(GroupMessage.query.filter_by(deleted_for_everyone=False).count(), 1)

    def test_expiry_replaces_leased_delivery_and_recovers_after_cache_outage(self):
        from app.services import durable_messaging as delivery, public_room_message_expiry_service as expiry
        from app.models.chat_message_model import GroupMessage, MessageDispatch
        gid = self._create_public_room()
        alice = self._connect(self.alice_token)
        alice.emit("join_group", {"group_id": gid})
        with patch.dict(self.app.config, MESSAGING_EXTERNAL_SCHEDULER=True, DURABLE_MESSAGING=True), self.app.app_context():
            self._emit_group_message(alice, {"group_id": gid, "message": "test", "type": "text",
                                             "client_message_id": "expiry-op"})
            row = GroupMessage.query.filter_by(group_id=gid).one()
            row.expires_at = datetime.utcnow() - timedelta(seconds=1)
            self.db.session.commit()
            original, = delivery.claim()
            self.assertEqual(expiry.expire_due_batch(), 1)
            self.assertFalse(delivery.process(*original))
            self.assertTrue(GroupMessage.query.one().deleted_for_everyone)
            self.assertEqual(MessageDispatch.query.one().kind, "expiry")
            with patch.object(delivery.repo, "cache_group_expiry", side_effect=ConnectionError):
                self.assertFalse(delivery.process(*delivery.claim()[0]))
            job = MessageDispatch.query.one()
            self.assertIsNone(job.completed_at)
            self.assertEqual(job.error_class, "ConnectionError")
            job.available_at = datetime.utcnow() - timedelta(seconds=1)
            self.db.session.commit()
            self.assertTrue(delivery.process(*delivery.claim()[0]))
            self.assertEqual(delivery.claim(), [])
            self.assertEqual(expiry.expire_due_batch(), 0)

    def test_public_room_message_expiry_deletes_message_for_everyone(self):
        group_id = self._create_public_room()
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        alice.emit("join_group", {"group_id": group_id})
        bob.emit("join_group", {"group_id": group_id})
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "expires soon",
                "type": "text",
            },
        )
        alice_events = alice.get_received()
        message_id = None
        for event in alice_events:
            if event["name"] == "group_message_sent":
                message_id = event["args"][0].get("message_id")
                break
        self.assertTrue(message_id)

        with self.app.app_context():
            from app.models.chat_message_model import GroupMessage
            from app.services import public_room_message_expiry_service

            row = GroupMessage.query.filter_by(group_id=group_id, message_id=message_id).one()
            row.expires_at = (datetime.now(timezone.utc) - timedelta(seconds=1)).replace(tzinfo=None)
            self.db.session.commit()

            expired = public_room_message_expiry_service.expire_public_room_message(
                group_id=group_id,
                message_id=message_id,
            )
            self.assertTrue(expired)

        alice_after = alice.get_received()
        bob_after = bob.get_received()
        alice_deleted = [event for event in alice_after if event["name"] == "group_message_deleted"]
        bob_deleted = [event for event in bob_after if event["name"] == "group_message_deleted"]
        self.assertGreaterEqual(len(alice_deleted), 1)
        self.assertGreaterEqual(len(bob_deleted), 1)

        with self.app.app_context():
            from app.models.chat_message_model import GroupMessage

            row = GroupMessage.query.filter_by(message_id=message_id).first()
            self.assertIsNotNone(row)
            self.assertTrue(row.deleted_for_everyone)

    def test_online_recipient_receives_live_message(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-msg-1", "encrypted_key": "key-1"},
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)

        new_message_events = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(new_message_events), 1)
        payload = new_message_events[0]["args"][0]
        private_notification_events = [
            event for event in bob_events if event["name"] == "new_notification"
        ]
        self.assertEqual(len(private_notification_events), 0)

        self.assertEqual(payload["from"], "alice")
        self.assertEqual(payload["message"], "enc-msg-1")
        self.assertEqual(payload["encrypted_key"], "key-1")

        self.assertEqual(self.message_service.receive_messages("bob"), [])

    def test_private_message_sent_ack_echoes_client_message_id(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {
                "to": "bob",
                "message": "enc-msg-correlation",
                "encrypted_key": "key-correlation",
                "client_message_id": "client-private-123",
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        self.assertEqual(
            sent_events[0]["args"][0].get("client_message_id"),
            "client-private-123",
        )

        live_events = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(live_events), 1)
        self.assertEqual(
            live_events[0]["args"][0].get("client_message_id"),
            "client-private-123",
        )

    def test_private_send_rejects_a_stale_phone_key(self):
        now = self._connect(self.alice_token)
        peer = self._connect(self.bob_token)
        now.get_received()
        peer.get_received()
        self._emit_private_message(now, {
            "to": "bob",
            "message": "encrypted-before-switch",
            "encrypted_key": "encrypted-key",
            "client_message_id": "stale-phone-send",
            "sender_public_key": "previous-phone-key",
        })
        errors = [event["args"][0] for event in now.get_received() if event["name"] == "message_error"]
        self.assertEqual(errors[0]["code"], "stale_sender_key")
        self.assertEqual(errors[0]["client_message_id"], "stale-phone-send")
        self.assertFalse(any(event["name"] == "new_message" for event in peer.get_received()))

    def test_private_send_rejects_missing_client_message_id(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        alice.emit(
            "send_message",
            {
                "to": "bob",
                "message": "enc-msg-missing-client-id",
                "encrypted_key": "key-missing-client-id",
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        error_events = [event for event in alice_events if event["name"] == "message_error"]
        self.assertEqual(len(error_events), 1)
        self.assertEqual(
            error_events[0]["args"][0].get("code"),
            "invalid_client_message_id",
        )
        self.assertIn("required", error_events[0]["args"][0].get("error", "").lower())

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 0)
        live_events = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(live_events), 0)

    def test_private_retry_with_same_client_message_id_is_idempotent(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        send_payload = {
            "to": "bob",
            "message": "enc-msg-idempotent",
            "encrypted_key": "key-idempotent",
            "client_message_id": "client-private-idempotent-1",
        }
        self._emit_private_message(alice, send_payload)

        first_alice_events = alice.get_received()
        first_bob_events = bob.get_received()

        first_sent_events = [
            event for event in first_alice_events if event["name"] == "message_sent"
        ]
        first_live_events = [
            event for event in first_bob_events if event["name"] == "new_message"
        ]
        self.assertEqual(len(first_sent_events), 1)
        self.assertEqual(len(first_live_events), 1)

        first_sent_payload = first_sent_events[0]["args"][0]
        first_message_id = first_sent_payload["message_id"]
        first_timestamp = first_sent_payload["timestamp"]

        self._emit_private_message(alice, send_payload)
        second_alice_events = alice.get_received()
        second_bob_events = bob.get_received()

        second_sent_events = [
            event for event in second_alice_events if event["name"] == "message_sent"
        ]
        second_live_events = [
            event for event in second_bob_events if event["name"] == "new_message"
        ]
        self.assertEqual(len(second_sent_events), 1)
        self.assertEqual(len(second_live_events), 0)
        self.assertEqual(second_sent_events[0]["args"][0]["message_id"], first_message_id)
        self.assertEqual(second_sent_events[0]["args"][0]["timestamp"], first_timestamp)

        with self.app.app_context():
            from app.models.chat_message_model import PrivateMessage

            rows = PrivateMessage.query.filter_by(
                sender_username="alice",
                recipient_username="bob",
                client_message_id="client-private-idempotent-1",
            ).all()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].message_id, first_message_id)

    def test_contacts_updated_emits_incremental_payload(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-delta-1", "encrypted_key": "key-delta-1"},
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sender_contacts_events = [
            event for event in alice_events if event["name"] == "contacts_updated"
        ]
        recipient_contacts_events = [
            event for event in bob_events if event["name"] == "contacts_updated"
        ]

        self.assertEqual(len(sender_contacts_events), 1)
        self.assertEqual(len(recipient_contacts_events), 1)

        sender_payload = sender_contacts_events[0]["args"][0]
        recipient_payload = recipient_contacts_events[0]["args"][0]

        self.assertEqual(sender_payload.get("contact"), "bob")
        self.assertEqual(sender_payload.get("sync_reason"), "outgoing_message")
        self.assertIn("has_unread", sender_payload)
        self.assertIn("unread_count", sender_payload)

        self.assertEqual(recipient_payload.get("contact"), "alice")
        self.assertEqual(recipient_payload.get("sync_reason"), "incoming_message")
        self.assertIn("has_unread", recipient_payload)
        self.assertIn("unread_count", recipient_payload)

    def test_offline_recipient_gets_pending_messages_on_connect(self):
        alice = self._connect(self.alice_token)
        alice.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-msg-2", "encrypted_key": "key-2"},
        )
        alice_events = alice.get_received()

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)

        bob = self._connect(self.bob_token)
        bob_events = bob.get_received()

        pending_events = [
            event for event in bob_events if event["name"] == "pending_messages"
        ]
        self.assertEqual(len(pending_events), 1)

        messages = pending_events[0]["args"][0]["messages"]
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0]["from"], "alice")
        self.assertEqual(messages[0]["message"], "enc-msg-2")
        self.assertEqual(messages[0]["encrypted_key"], "key-2")

        self.assertEqual(self.message_service.receive_messages("bob"), [])

    def test_private_pending_survives_transient_redis_reset(self):
        alice = self._connect(self.alice_token)
        alice.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-durable", "encrypted_key": "key-durable"},
        )
        sent_events = [event for event in alice.get_received() if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        self.fake_redis.clear()

        bob = self._connect(self.bob_token)
        bob_events = bob.get_received()
        pending_events = [event for event in bob_events if event["name"] == "pending_messages"]
        self.assertEqual(len(pending_events), 1)
        pending_messages = pending_events[0]["args"][0]["messages"]
        self.assertEqual(len(pending_messages), 1)
        self.assertEqual(pending_messages[0]["message_id"], message_id)

    def test_group_pending_survives_transient_redis_reset(self):
        group_id = self._create_group(name="durable-group")

        alice = self._connect(self.alice_token)
        alice.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-durable",
                "encrypted_keys": {
                    "alice": "alice-key",
                    "bob": "bob-key",
                },
            },
        )
        sent_events = [event for event in alice.get_received() if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        self.fake_redis.clear()

        bob = self._connect(self.bob_token)
        bob_events = bob.get_received()
        pending_events = [event for event in bob_events if event["name"] == "pending_group_messages"]
        self.assertEqual(len(pending_events), 1)
        payload = pending_events[0]["args"][0]
        self.assertEqual(payload["group_id"], group_id)
        self.assertEqual(len(payload["messages"]), 1)
        self.assertEqual(payload["messages"][0]["message_id"], message_id)
        self.assertEqual(payload["messages"][0]["encrypted_keys"], {"bob": "bob-key"})
        self.assertEqual(payload["messages"][0]["encrypted_key"], "bob-key")

    def test_group_live_delivery_scopes_encrypted_key_per_recipient(self):
        group_id = self._create_group(name="recipient-scoped-group")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-live",
                "encrypted_keys": {
                    "alice": "alice-live-key",
                    "bob": "bob-live-key",
                },
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        alice_group_events = [
            event for event in alice_events if event["name"] == "new_group_message"
        ]
        bob_group_events = [
            event for event in bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(alice_group_events), 1)
        self.assertEqual(len(bob_group_events), 1)

        alice_payload = alice_group_events[0]["args"][0]
        bob_payload = bob_group_events[0]["args"][0]

        self.assertEqual(alice_payload["encrypted_keys"], {"alice": "alice-live-key"})
        self.assertEqual(alice_payload["encrypted_key"], "alice-live-key")
        self.assertEqual(bob_payload["encrypted_keys"], {"bob": "bob-live-key"})
        self.assertEqual(bob_payload["encrypted_key"], "bob-live-key")

        sent_events = [
            event for event in alice_events if event["name"] == "group_message_sent"
        ]
        self.assertEqual(len(sent_events), 1)

    def test_group_send_rejects_a_stale_phone_key(self):
        group_id = self._create_group(name="stale-phone-key")
        alice = self._connect(self.alice_token)
        alice.get_received()
        self._emit_group_message(alice, {
            "group_id": group_id,
            "message": "encrypted-before-switch",
            "encrypted_keys": {"alice": "alice-key", "bob": "bob-key"},
            "client_message_id": "stale-group-send",
            "sender_public_key": "previous-phone-key",
        })
        errors = [event["args"][0] for event in alice.get_received() if event["name"] == "message_error"]
        self.assertEqual(errors[0]["code"], "stale_sender_key")
        self.assertEqual(errors[0]["client_message_id"], "stale-group-send")

    def test_group_message_sent_ack_echoes_client_message_id(self):
        group_id = self._create_group(name="group-correlation")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-correlation",
                "encrypted_keys": {
                    "alice": "alice-key",
                    "bob": "bob-key",
                },
                "client_message_id": "client-group-123",
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [
            event for event in alice_events if event["name"] == "group_message_sent"
        ]
        self.assertEqual(len(sent_events), 1)
        self.assertEqual(
            sent_events[0]["args"][0].get("client_message_id"),
            "client-group-123",
        )

        group_events = [
            event for event in bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(group_events), 1)
        self.assertEqual(
            group_events[0]["args"][0].get("client_message_id"),
            "client-group-123",
        )

    def test_group_send_accepts_recipient_key_records_contract(self):
        group_id = self._create_group(name="group-key-records")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-records",
                "group_key_ref": "sender-key-ref-1",
                "recipient_key_records": [
                    {"recipient": "alice", "encrypted_key": "alice-key-record"},
                    {"recipient": "bob", "encrypted_key": "bob-key-record"},
                ],
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [
            event for event in alice_events if event["name"] == "group_message_sent"
        ]
        self.assertEqual(len(sent_events), 1)

        bob_group_events = [
            event for event in bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(bob_group_events), 1)
        bob_payload = bob_group_events[0]["args"][0]
        self.assertEqual(bob_payload.get("encrypted_key"), "bob-key-record")
        self.assertEqual(bob_payload.get("encrypted_keys"), {"bob": "bob-key-record"})

    def test_group_send_can_reuse_group_key_ref_without_reuploading_records(self):
        group_id = self._create_group(name="group-key-ref-reuse")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        shared_key_ref = "sender-key-ref-reuse"
        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-first",
                "group_key_ref": shared_key_ref,
                "recipient_key_records": [
                    {"recipient": "alice", "encrypted_key": "alice-key-reuse"},
                    {"recipient": "bob", "encrypted_key": "bob-key-reuse"},
                ],
                "client_message_id": "client-group-reuse-1",
            },
        )
        first_alice_events = alice.get_received()
        first_bob_events = bob.get_received()
        self.assertEqual(
            len([event for event in first_alice_events if event["name"] == "group_message_sent"]),
            1,
        )
        first_bob_group_events = [
            event for event in first_bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(first_bob_group_events), 1)
        self.assertEqual(
            first_bob_group_events[0]["args"][0].get("encrypted_key"),
            "bob-key-reuse",
        )

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-second",
                "group_key_ref": shared_key_ref,
                "client_message_id": "client-group-reuse-2",
            },
        )
        second_alice_events = alice.get_received()
        second_bob_events = bob.get_received()

        second_sent_events = [
            event for event in second_alice_events if event["name"] == "group_message_sent"
        ]
        self.assertEqual(len(second_sent_events), 1)
        second_bob_group_events = [
            event for event in second_bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(second_bob_group_events), 1)
        self.assertEqual(
            second_bob_group_events[0]["args"][0].get("encrypted_key"),
            "bob-key-reuse",
        )

    def test_group_send_rejects_missing_client_message_id(self):
        group_id = self._create_group(name="group-missing-client-id")
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        alice.emit(
            "send_group_message",
            {
                "group_id": group_id,
                "message": "enc-group-missing-client-id",
                "encrypted_keys": {
                    "alice": "alice-key",
                    "bob": "bob-key",
                },
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        error_events = [event for event in alice_events if event["name"] == "message_error"]
        self.assertEqual(len(error_events), 1)
        self.assertEqual(
            error_events[0]["args"][0].get("code"),
            "invalid_client_message_id",
        )
        self.assertIn("required", error_events[0]["args"][0].get("error", "").lower())

        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 0)
        group_events = [
            event for event in bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(group_events), 0)

    def test_group_retry_with_same_client_message_id_is_idempotent(self):
        group_id = self._create_group(name="group-idempotent")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        send_payload = {
            "group_id": group_id,
            "message": "enc-group-idempotent",
            "encrypted_keys": {
                "alice": "alice-key",
                "bob": "bob-key",
            },
            "client_message_id": "client-group-idempotent-1",
        }
        self._emit_group_message(alice, send_payload)

        first_alice_events = alice.get_received()
        first_bob_events = bob.get_received()

        first_sent_events = [
            event for event in first_alice_events if event["name"] == "group_message_sent"
        ]
        first_bob_group_events = [
            event for event in first_bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(first_sent_events), 1)
        self.assertEqual(len(first_bob_group_events), 1)

        first_sent_payload = first_sent_events[0]["args"][0]
        first_message_id = first_sent_payload["message_id"]
        first_timestamp = first_sent_payload["timestamp"]

        self._emit_group_message(alice, send_payload)
        second_alice_events = alice.get_received()
        second_bob_events = bob.get_received()

        second_sent_events = [
            event for event in second_alice_events if event["name"] == "group_message_sent"
        ]
        second_bob_group_events = [
            event for event in second_bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(second_sent_events), 1)
        self.assertEqual(len(second_bob_group_events), 0)
        self.assertEqual(second_sent_events[0]["args"][0]["message_id"], first_message_id)
        self.assertEqual(second_sent_events[0]["args"][0]["timestamp"], first_timestamp)

        with self.app.app_context():
            from app.models.chat_message_model import GroupMessage

            rows = GroupMessage.query.filter_by(
                sender_username="alice",
                group_id=group_id,
                client_message_id="client-group-idempotent-1",
            ).all()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].message_id, first_message_id)

    def test_group_ack_marks_delivery_without_marking_seen(self):
        group_id = self._create_group(name="group-delivery-read-separation")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-delivery",
                "encrypted_keys": {
                    "alice": "alice-key",
                    "bob": "bob-key",
                },
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        incoming_events = [event for event in bob_events if event["name"] == "new_group_message"]
        self.assertEqual(len(incoming_events), 1)
        self.assertEqual(incoming_events[0]["args"][0]["message_id"], message_id)

        bob.emit(
            "ack_group_messages",
            {"group_id": group_id, "message_ids": [message_id]},
        )
        ack_events = [event for event in bob.get_received() if event["name"] == "ack_group_confirmed"]
        self.assertEqual(len(ack_events), 1)
        self.assertEqual(ack_events[0]["args"][0]["removed"], 1)

        alice_after_ack = alice.get_received()
        delivered_events = [
            event for event in alice_after_ack if event["name"] == "group_message_delivered"
        ]
        seen_events = [
            event for event in alice_after_ack if event["name"] == "group_message_seen"
        ]
        self.assertEqual(len(delivered_events), 1)
        self.assertEqual(delivered_events[0]["args"][0]["message_id"], message_id)
        self.assertEqual(delivered_events[0]["args"][0]["delivered_to"], "bob")
        self.assertEqual(len(seen_events), 0)

        alice.emit(
            "get_group_delivered_messages",
            {"group_id": group_id, "message_ids": [message_id]},
        )
        delivered_status_events = [
            event for event in alice.get_received() if event["name"] == "group_delivered_messages_status"
        ]
        self.assertEqual(len(delivered_status_events), 1)
        self.assertIn(message_id, delivered_status_events[0]["args"][0]["message_ids"])

        alice.emit(
            "get_group_seen_messages",
            {"group_id": group_id, "message_ids": [message_id]},
        )
        seen_status_events = [
            event for event in alice.get_received() if event["name"] == "group_seen_messages_status"
        ]
        self.assertEqual(len(seen_status_events), 1)
        self.assertEqual(seen_status_events[0]["args"][0]["message_ids"], [])

    def test_group_mark_read_emits_seen_after_delivery_ack(self):
        group_id = self._create_group(name="group-read-explicit")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-read",
                "encrypted_keys": {
                    "alice": "alice-key",
                    "bob": "bob-key",
                },
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]
        self.assertTrue(any(event["name"] == "new_group_message" for event in bob_events))

        bob.emit(
            "ack_group_messages",
            {"group_id": group_id, "message_ids": [message_id]},
        )
        bob.get_received()
        alice.get_received()

        bob.emit(
            "mark_read_group_messages",
            {"group_id": group_id, "message_ids": [message_id]},
        )
        read_events = [event for event in bob.get_received() if event["name"] == "group_read_confirmed"]
        self.assertEqual(len(read_events), 1)
        self.assertEqual(read_events[0]["args"][0]["marked"], 1)

        alice_after_read = alice.get_received()
        seen_events = [event for event in alice_after_read if event["name"] == "group_message_seen"]
        self.assertEqual(len(seen_events), 1)
        self.assertEqual(seen_events[0]["args"][0]["message_id"], message_id)
        self.assertEqual(seen_events[0]["args"][0]["seen_by"], "bob")

        alice.emit(
            "get_group_seen_messages",
            {"group_id": group_id, "message_ids": [message_id]},
        )
        seen_status_events = [
            event for event in alice.get_received() if event["name"] == "group_seen_messages_status"
        ]
        self.assertEqual(len(seen_status_events), 1)
        self.assertIn(message_id, seen_status_events[0]["args"][0]["message_ids"])

    def test_removed_member_stops_receiving_group_realtime_events(self):
        group_id = self._create_group(name="membership-safe-group")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        bob.emit("join_group", {"group_id": group_id})
        bob.get_received()

        remove_response = self.app.test_client().delete(
            f"/api/groups/{group_id}/members/bob",
            headers=self._auth_headers(self.alice_token),
        )
        self.assertEqual(remove_response.status_code, 200)

        bob_after_removal = bob.get_received()
        revoked_events = [
            event for event in bob_after_removal if event["name"] == "group_membership_revoked"
        ]
        self.assertEqual(len(revoked_events), 1)
        self.assertEqual(revoked_events[0]["args"][0]["group_id"], group_id)

        bob.emit(
            "ack_group_messages",
            {"group_id": group_id, "message_ids": ["non-existent-message-id"]},
        )
        membership_errors = [
            event
            for event in bob.get_received()
            if event["name"] == "message_error"
            and "not a member" in event["args"][0].get("error", "").lower()
        ]
        self.assertGreaterEqual(len(membership_errors), 1)

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-after-removal",
                "encrypted_keys": {"alice": "alice-key"},
            },
        )
        alice_events = alice.get_received()
        sent_events = [
            event for event in alice_events if event["name"] == "group_message_sent"
        ]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        bob_realtime_after_send = bob.get_received()
        bob_new_group_events = [
            event for event in bob_realtime_after_send if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(bob_new_group_events), 0)

        alice.emit(
            "delete_group_message",
            {"group_id": group_id, "message_id": message_id},
        )
        alice.get_received()
        bob_after_delete = bob.get_received()
        leaked_delete_events = [
            event for event in bob_after_delete if event["name"] == "group_message_deleted"
        ]
        self.assertEqual(len(leaked_delete_events), 0)

    def test_group_delivery_revalidates_members_on_membership_version_change(self):
        group_id = self._create_group(name="membership-version-race-group")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        remove_response = self.app.test_client().delete(
            f"/api/groups/{group_id}/members/bob",
            headers=self._auth_headers(self.alice_token),
        )
        self.assertEqual(remove_response.status_code, 200)
        bob.get_received()

        with self.app.app_context():
            from app.repositories import group_repository as group_repo

            real_get_member_usernames = group_repo.get_group_member_usernames

        version_sequence = iter([1, 2, 2, 2, 2, 2])
        member_call_count = {"value": 0}

        def fake_membership_version(_group_id):
            try:
                return next(version_sequence)
            except StopIteration:
                return 2

        def fake_member_usernames(_group_id):
            member_call_count["value"] += 1
            if member_call_count["value"] == 1:
                return ["alice", "bob"]
            return real_get_member_usernames(_group_id)

        with patch(
            "app.services.group_delivery_guard.group_repository.get_membership_version",
            side_effect=fake_membership_version,
        ):
            with patch(
                "app.services.group_delivery_guard.group_repository.get_group_member_usernames",
                side_effect=fake_member_usernames,
            ):
                self._emit_group_message(
                    alice,
                    {
                        "group_id": group_id,
                        "message": "enc-race-safe",
                        "encrypted_keys": {
                            "alice": "alice-key",
                            "bob": "bob-key",
                        },
                    },
                )

        alice_events = alice.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        self.assertGreaterEqual(member_call_count["value"], 2)

        bob_events = bob.get_received()
        leaked_messages = [event for event in bob_events if event["name"] == "new_group_message"]
        self.assertEqual(len(leaked_messages), 0)

    def test_readded_member_requires_rejoin_for_group_realtime_delivery(self):
        group_id = self._create_group(name="group-rejoin-required")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        remove_response = self.app.test_client().delete(
            f"/api/groups/{group_id}/members/bob",
            headers=self._auth_headers(self.alice_token),
        )
        self.assertEqual(remove_response.status_code, 200)
        bob.get_received()

        with self.app.app_context():
            from app.repositories import group_repository, user_repository

            bob_user = user_repository.get_by_username("bob")
            self.assertIsNotNone(bob_user)
            readded = group_repository.add_member(group_id, bob_user.id)
            self.assertTrue(readded)
            group_repository.bump_membership_version(group_id)

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-before-rejoin",
                "encrypted_keys": {
                    "alice": "alice-key-1",
                    "bob": "bob-key-1",
                },
            },
        )
        alice.get_received()
        bob_before_join = bob.get_received()
        before_join_events = [
            event for event in bob_before_join if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(before_join_events), 0)

        bob.emit("join_group", {"group_id": group_id})
        joined_events = [event for event in bob.get_received() if event["name"] == "group_joined"]
        self.assertEqual(len(joined_events), 1)
        self.assertEqual(joined_events[0]["args"][0]["group_id"], group_id)

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-after-rejoin",
                "encrypted_keys": {
                    "alice": "alice-key-2",
                    "bob": "bob-key-2",
                },
            },
        )
        alice.get_received()
        bob_after_join = bob.get_received()
        after_join_events = [
            event for event in bob_after_join if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(after_join_events), 1)

    def test_join_group_syncs_pending_messages_as_seen(self):
        group_id = self._create_group(name="group-read-sync")

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-before-join-sync",
                "encrypted_keys": {
                    "alice": "alice-key-sync",
                    "bob": "bob-key-sync",
                },
            },
        )

        alice_events = alice.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        # Bob may receive live group events while on the main screen, but unread
        # still remains until the group chat is explicitly opened and synced.
        bob.get_received()

        bob.emit("join_group", {"group_id": group_id})
        bob_after_join = bob.get_received()
        joined_events = [event for event in bob_after_join if event["name"] == "group_joined"]
        self.assertEqual(len(joined_events), 1)
        read_sync_events = [
            event for event in bob_after_join if event["name"] == "group_read_state_synced"
        ]
        self.assertEqual(len(read_sync_events), 1)
        self.assertEqual(read_sync_events[0]["args"][0]["group_id"], group_id)
        self.assertGreaterEqual(read_sync_events[0]["args"][0]["marked"], 1)
        pending_group_events = [
            event for event in bob_after_join if event["name"] == "pending_group_messages"
        ]
        self.assertEqual(len(pending_group_events), 1)
        self.assertEqual(pending_group_events[0]["args"][0]["group_id"], group_id)
        pending_message_ids = [
            payload.get("message_id")
            for payload in pending_group_events[0]["args"][0].get("messages", [])
            if isinstance(payload, dict)
        ]
        self.assertIn(message_id, pending_message_ids)

        alice_after_join = alice.get_received()
        delivered_status_events = [
            event
            for event in alice_after_join
            if event["name"] == "group_delivered_messages_status"
        ]
        seen_status_events = [
            event
            for event in alice_after_join
            if event["name"] == "group_seen_messages_status"
        ]
        self.assertTrue(
            any(
                event["args"][0].get("group_id") == group_id
                and message_id in event["args"][0].get("message_ids", [])
                for event in delivered_status_events
            )
        )
        self.assertTrue(
            any(
                event["args"][0].get("group_id") == group_id
                and message_id in event["args"][0].get("message_ids", [])
                for event in seen_status_events
            )
        )

        with self.app.app_context():
            pending_count = self.message_service.get_group_pending_count("bob", group_id)
            self.assertEqual(pending_count, 0)

    def test_group_send_requires_async_enqueue_in_production_when_worker_unavailable(self):
        group_id = self._create_group(name="prod-queue-required-group")

        old_env = self.app.config.get("APP_ENV")
        old_async_enabled = self.app.config.get("ASYNC_TASKS_ENABLED")
        old_inline_fallback = self.app.config.get("ASYNC_TASK_INLINE_FALLBACK")
        self.app.config["APP_ENV"] = "production"
        self.app.config["ASYNC_TASKS_ENABLED"] = True
        self.app.config["ASYNC_TASK_INLINE_FALLBACK"] = True

        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        try:
            with patch(
                "app.socket_events.async_task_service.enqueue_group_message_side_effects",
                return_value=False,
            ):
                with patch(
                    "app.socket_events.group_notification_service.dispatch_group_message_side_effects"
                ) as inline_mock:
                    self._emit_group_message(
                        alice,
                        {
                            "group_id": group_id,
                            "message": "enc-prod-queue-required",
                            "encrypted_keys": {
                                "alice": "alice-key",
                                "bob": "bob-key",
                            },
                            "client_message_id": "client-group-fail-1",
                        },
                    )
                    alice_events = alice.get_received()
                    bob_events = bob.get_received()

            inline_mock.assert_not_called()
        finally:
            self.app.config["APP_ENV"] = old_env
            self.app.config["ASYNC_TASKS_ENABLED"] = old_async_enabled
            self.app.config["ASYNC_TASK_INLINE_FALLBACK"] = old_inline_fallback

        sender_errors = [
            event for event in alice_events if event["name"] == "message_error"
        ]
        self.assertEqual(len(sender_errors), 1)
        self.assertIn(
            "temporarily unavailable",
            sender_errors[0]["args"][0].get("error", "").lower(),
        )
        self.assertEqual(
            sender_errors[0]["args"][0].get("code"),
            "group_side_effects_unavailable",
        )
        self.assertEqual(
            sender_errors[0]["args"][0].get("client_message_id"),
            "client-group-fail-1",
        )

        send_acks = [
            event for event in alice_events if event["name"] == "group_message_sent"
        ]
        self.assertEqual(len(send_acks), 0)

        bob_group_messages = [
            event for event in bob_events if event["name"] == "new_group_message"
        ]
        self.assertEqual(len(bob_group_messages), 0)

    def test_ack_marks_message_delivered_without_marking_seen(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-delivered", "encrypted_key": "key-delivered"},
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        incoming = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(incoming), 1)
        self.assertEqual(incoming[0]["args"][0]["message_id"], message_id)

        bob.emit("ack_messages", {"chat_id": "alice", "message_ids": [message_id]})
        bob.get_received()

        alice_after_ack = alice.get_received()
        delivered_events = [event for event in alice_after_ack if event["name"] == "message_delivered"]
        seen_events = [event for event in alice_after_ack if event["name"] == "message_seen"]

        self.assertEqual(len(delivered_events), 1)
        self.assertEqual(delivered_events[0]["args"][0]["message_id"], message_id)
        self.assertEqual(delivered_events[0]["args"][0]["chat_id"], "bob")
        self.assertEqual(len(seen_events), 0)

        alice.emit("get_delivered_messages", {"chat_id": "bob", "message_ids": [message_id]})
        delivered_status_events = [
            event for event in alice.get_received() if event["name"] == "delivered_messages_status"
        ]
        self.assertEqual(len(delivered_status_events), 1)
        self.assertIn(message_id, delivered_status_events[0]["args"][0]["message_ids"])

        alice.emit("get_seen_messages", {"chat_id": "bob", "message_ids": [message_id]})
        seen_status_events = [
            event for event in alice.get_received() if event["name"] == "seen_messages_status"
        ]
        self.assertEqual(len(seen_status_events), 1)
        self.assertEqual(seen_status_events[0]["args"][0]["message_ids"], [])

    def test_mark_read_messages_emits_seen_event(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-read", "encrypted_key": "key-read"},
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()
        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        incoming = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(incoming), 1)
        self.assertEqual(incoming[0]["args"][0]["message_id"], message_id)

        bob.emit("ack_messages", {"chat_id": "alice", "message_ids": [message_id]})
        bob.get_received()
        alice.get_received()

        bob.emit("mark_read_messages", {"chat_id": "alice", "message_ids": [message_id]})
        read_confirmed = [event for event in bob.get_received() if event["name"] == "read_confirmed"]
        self.assertEqual(len(read_confirmed), 1)
        self.assertEqual(read_confirmed[0]["args"][0]["marked"], 1)

        alice_after_read = alice.get_received()
        seen_events = [event for event in alice_after_read if event["name"] == "message_seen"]
        self.assertEqual(len(seen_events), 1)
        self.assertEqual(seen_events[0]["args"][0]["message_id"], message_id)
        self.assertEqual(seen_events[0]["args"][0]["chat_id"], "bob")

        alice.emit("get_seen_messages", {"chat_id": "bob", "message_ids": [message_id]})
        seen_status_events = [
            event for event in alice.get_received() if event["name"] == "seen_messages_status"
        ]
        self.assertEqual(len(seen_status_events), 1)
        self.assertIn(message_id, seen_status_events[0]["args"][0]["message_ids"])

    def test_sync_private_chat_read_state_clears_unread_and_emits_status_updates(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {
                "to": "bob",
                "message": "enc-sync-open",
                "encrypted_key": "key-sync-open",
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()
        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]
        self.assertTrue(any(event["name"] == "new_message" for event in bob_events))

        bob.emit("sync_private_chat_read_state", {"chat_id": "alice"})
        bob_sync_events = bob.get_received()
        sync_events = [
            event for event in bob_sync_events if event["name"] == "private_chat_state_synced"
        ]
        self.assertEqual(len(sync_events), 1)
        self.assertEqual(sync_events[0]["args"][0]["chat_id"], "alice")
        self.assertGreaterEqual(sync_events[0]["args"][0]["marked_delivered"], 1)
        self.assertGreaterEqual(sync_events[0]["args"][0]["marked_seen"], 1)

        contacts_updates = [
            event for event in bob_sync_events if event["name"] == "contacts_updated"
        ]
        self.assertTrue(
            any(
                event["args"][0].get("contact") == "alice"
                and event["args"][0].get("has_unread") is False
                and int(event["args"][0].get("unread_count", 0)) == 0
                for event in contacts_updates
            )
        )

        alice_after_sync = alice.get_received()
        delivered_status_events = [
            event
            for event in alice_after_sync
            if event["name"] == "delivered_messages_status"
        ]
        seen_status_events = [
            event
            for event in alice_after_sync
            if event["name"] == "seen_messages_status"
        ]
        self.assertTrue(
            any(
                event["args"][0].get("chat_id") == "bob"
                and message_id in event["args"][0].get("message_ids", [])
                for event in delivered_status_events
            )
        )
        self.assertTrue(
            any(
                event["args"][0].get("chat_id") == "bob"
                and message_id in event["args"][0].get("message_ids", [])
                for event in seen_status_events
            )
        )

        with self.app.app_context():
            from app.services import notification_service

            unread_snapshot = notification_service.get_sender_unread_summary("bob", "alice")
            self.assertEqual(unread_snapshot.get("count", 0), 0)

    def test_ack_unknown_message_id_returns_removed_zero_with_reason(self):
        bob = self._connect(self.bob_token)
        bob.get_received()

        bob.emit(
            "ack_messages",
            {"chat_id": "alice", "message_ids": ["missing-message-id"]},
        )
        ack_events = [event for event in bob.get_received() if event["name"] == "ack_confirmed"]
        self.assertEqual(len(ack_events), 1)
        ack_payload = ack_events[0]["args"][0]
        self.assertEqual(ack_payload.get("removed"), 0)

        ignored = ack_payload.get("ignored", [])
        self.assertTrue(
            any(
                entry.get("reason") == "unknown_message_ids"
                and "missing-message-id" in entry.get("message_ids", [])
                for entry in ignored
            )
        )

    def test_ack_wrong_chat_scope_does_not_mark_message_delivered(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        carol = self._connect(self.carol_token)

        alice.get_received()
        bob.get_received()
        carol.get_received()

        self._emit_private_message(
            carol,
            {"to": "bob", "message": "enc-from-carol", "encrypted_key": "key-carol"},
        )

        carol_events = carol.get_received()
        sent_events = [event for event in carol_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        bob.get_received()
        alice.get_received()

        bob.emit("ack_messages", {"chat_id": "alice", "message_ids": [message_id]})
        bob_ack_events = [event for event in bob.get_received() if event["name"] == "ack_confirmed"]
        self.assertEqual(len(bob_ack_events), 1)
        ack_payload = bob_ack_events[0]["args"][0]
        self.assertEqual(ack_payload.get("removed"), 0)
        self.assertTrue(
            any(
                entry.get("reason") == "wrong_chat_scope"
                and message_id in entry.get("message_ids", [])
                for entry in ack_payload.get("ignored", [])
            )
        )

        self.assertEqual(
            [event for event in carol.get_received() if event["name"] == "message_delivered"],
            [],
        )

    def test_mark_read_wrong_chat_scope_does_not_emit_seen(self):
        bob = self._connect(self.bob_token)
        carol = self._connect(self.carol_token)

        bob.get_received()
        carol.get_received()

        self._emit_private_message(
            carol,
            {"to": "bob", "message": "enc-read-carol", "encrypted_key": "key-read-carol"},
        )
        carol_events = carol.get_received()
        sent_events = [event for event in carol_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]

        bob.get_received()
        carol.get_received()

        bob.emit(
            "mark_read_messages",
            {"chat_id": "alice", "message_ids": [message_id, "missing-for-read"]},
        )
        read_events = [event for event in bob.get_received() if event["name"] == "read_confirmed"]
        self.assertEqual(len(read_events), 1)
        read_payload = read_events[0]["args"][0]
        self.assertEqual(read_payload.get("marked"), 0)

        ignored = read_payload.get("ignored", [])
        self.assertTrue(
            any(
                entry.get("reason") == "wrong_chat_scope"
                and message_id in entry.get("message_ids", [])
                for entry in ignored
            )
        )
        self.assertTrue(
            any(
                entry.get("reason") == "unknown_message_ids"
                and "missing-for-read" in entry.get("message_ids", [])
                for entry in ignored
            )
        )

        self.assertEqual(
            [event for event in carol.get_received() if event["name"] == "message_seen"],
            [],
        )

    def test_attachment_message_delivered_with_type(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        attachment = {
            "type": "image",
            "url": "https://cdn.example.com/messages/a.png",
            "mime_type": "image/png",
            "file_name": "a.png",
        }
        self._emit_private_message(
            alice,
            {
                "to": "bob",
                "message": None,
                "encrypted_key": "file-key-1",
                "type": "image",
                "attachment": attachment,
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        self.assertEqual(sent_events[0]["args"][0]["type"], "image")

        new_message_events = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(new_message_events), 1)
        payload = new_message_events[0]["args"][0]
        self.assertEqual(payload["type"], "image")
        self.assertEqual(payload["attachment"]["url"], attachment["url"])

    def test_post_share_message_type_is_delivered(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {
                "to": "bob",
                "message": "[POST_SHARE]|42|alice|hello",
                "encrypted_key": "post-key-1",
                "type": "post",
            },
        )

        alice_events = alice.get_received()
        bob_events = bob.get_received()

        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        self.assertEqual(sent_events[0]["args"][0]["type"], "post")

        new_message_events = [event for event in bob_events if event["name"] == "new_message"]
        self.assertEqual(len(new_message_events), 1)
        payload = new_message_events[0]["args"][0]
        self.assertEqual(payload["type"], "post")
        self.assertEqual(payload["message"], "[POST_SHARE]|42|alice|hello")

    def test_user_status_events_and_query(self):
        alice = self._connect(self.alice_token)
        alice.get_received()

        bob = self._connect(self.bob_token)
        alice_events = alice.get_received()
        status_events = [event for event in alice_events if event["name"] == "user_status"]
        self.assertTrue(any(e["args"][0]["username"] == "bob" and e["args"][0]["online"] for e in status_events))

        alice.emit("get_user_status", {"username": "bob"})
        queried = alice.get_received()
        query_events = [event for event in queried if event["name"] == "user_status"]
        self.assertTrue(any(e["args"][0]["username"] == "bob" and e["args"][0]["online"] for e in query_events))

        bob.disconnect()
        post_disconnect_events = alice.get_received()
        offline_events = [event for event in post_disconnect_events if event["name"] == "user_status"]
        self.assertTrue(any(e["args"][0]["username"] == "bob" and not e["args"][0]["online"] for e in offline_events))

    def test_user_status_transition_waits_for_last_active_connection(self):
        alice = self._connect(self.alice_token)
        alice.get_received()

        bob_first = self._connect(self.bob_token)
        first_online_events = [event for event in alice.get_received() if event["name"] == "user_status"]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and event["args"][0]["online"]
                for event in first_online_events
            )
        )

        bob_second = self._connect(self.bob_token)
        second_online_events = [event for event in alice.get_received() if event["name"] == "user_status"]
        self.assertFalse(
            any(
                event["args"][0]["username"] == "bob" and event["args"][0]["online"]
                for event in second_online_events
            )
        )

        bob_first.disconnect()
        partial_disconnect_events = [event for event in alice.get_received() if event["name"] == "user_status"]
        self.assertFalse(
            any(
                event["args"][0]["username"] == "bob" and not event["args"][0]["online"]
                for event in partial_disconnect_events
            )
        )

        alice.emit("get_user_status", {"username": "bob"})
        queried_while_one_connection_left = [
            event for event in alice.get_received() if event["name"] == "user_status"
        ]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and event["args"][0]["online"]
                for event in queried_while_one_connection_left
            )
        )

        bob_second.disconnect()
        final_disconnect_events = [event for event in alice.get_received() if event["name"] == "user_status"]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and not event["args"][0]["online"]
                for event in final_disconnect_events
            )
        )

    def test_remote_eviction_and_disconnect_require_live_matching_owner(self):
        events = self.socket_events
        self.fake_redis.sadd(events._presence_connections_key("alice"),
                             "remote:valid", "remote:expired", "remote:wrong", "malformed")
        self.fake_redis.setex(events._presence_connection_token_key("remote:valid"), 75, b"alice")
        self.fake_redis.setex(events._presence_connection_token_key("remote:wrong"), 75, "bob")
        with patch.object(self.socketio.server, "leave_room") as leave, \
                patch.object(self.socketio.server, "disconnect") as disconnect:
            self.assertEqual(events.evict_user_from_group_room("alice", 9, notify=False), 1)
            events.disconnect_account_sockets("alice")
            leave.assert_called_once_with("valid", "group_9", namespace="/")
            disconnect.assert_called_once_with("valid", namespace="/")

    def test_presence_refresh_restores_owners_and_local_fallback(self):
        events = self.socket_events
        events._register_user_sid("alice", "local")
        events._refresh_local_presence_connections()
        token = events._presence_connection_token("local")
        self.assertEqual(self.fake_redis.get(events._presence_connection_token_key(token)), "alice")
        self.assertTrue(events.is_user_online("alice"))
        with patch.object(self.fake_redis, "smembers", side_effect=ConnectionError):
            self.assertEqual(events._account_socket_ids("alice"), {"local"})

    def test_saturated_presence_skips_broadcast_but_keeps_online_state(self):
        with patch.object(self.socket_events._presence_broadcast_slots, "acquire", return_value=False), \
                patch.object(self.socketio, "emit", wraps=self.socketio.emit) as emit:
            bob = self._connect(self.bob_token)
            self.assertTrue(self.socket_events.is_user_online("bob"))
            bob.disconnect()
            self.assertFalse(self.socket_events.is_user_online("bob"))
            self.assertFalse(any(c.args[0] == "user_status" for c in emit.call_args_list))

    def test_presence_heartbeat_restores_expired_connection_token(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        self.fake_redis.delete(self._presence_token_key_for_user("bob"))

        alice.emit("get_user_status", {"username": "bob"})
        offline_status_events = [
            event for event in alice.get_received() if event["name"] == "user_status"
        ]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and not event["args"][0]["online"]
                for event in offline_status_events
            )
        )

        bob.emit("presence_heartbeat", {})
        heartbeat_ack_events = [
            event for event in bob.get_received() if event["name"] == "presence_heartbeat_ack"
        ]
        self.assertEqual(len(heartbeat_ack_events), 1)
        self.assertTrue(heartbeat_ack_events[0]["args"][0]["online"])

        recovered_online_events = [
            event for event in alice.get_received() if event["name"] == "user_status"
        ]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and event["args"][0]["online"]
                for event in recovered_online_events
            )
        )

        alice.emit("get_user_status", {"username": "bob"})
        final_status_events = [
            event for event in alice.get_received() if event["name"] == "user_status"
        ]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and event["args"][0]["online"]
                for event in final_status_events
            )
        )

    def test_stale_presence_token_cleanup_preserves_other_active_connection(self):
        alice = self._connect(self.alice_token)
        alice.get_received()

        bob_first = self._connect(self.bob_token)
        alice.get_received()
        bob_second = self._connect(self.bob_token)
        bob_second.get_received()

        if hasattr(self.socket_events, "_presence_state_lock"):
            with self.socket_events._presence_state_lock:
                first_sid = next(iter(set(self.socket_events._user_sids.get("bob", set()))))
        else:
            first_sid = next(iter(self.socket_events._user_sids.get("bob", set())))
        first_token = self.socket_events._presence_connection_token(first_sid)
        first_token_key = self.socket_events._presence_connection_token_key(first_token)
        self.fake_redis.delete(first_token_key)

        alice.emit("get_user_status", {"username": "bob"})
        status_events = [event for event in alice.get_received() if event["name"] == "user_status"]
        self.assertTrue(
            any(
                event["args"][0]["username"] == "bob" and event["args"][0]["online"]
                for event in status_events
            )
        )

    def test_group_online_users_snapshot_socket_event(self):
        group_id = self._create_group(name="group-online-snapshot")
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        alice.emit("get_group_online_users", {"group_id": group_id})
        snapshot_events = [
            event for event in alice.get_received() if event["name"] == "group_online_users"
        ]
        self.assertEqual(len(snapshot_events), 1)

        payload = snapshot_events[0]["args"][0]
        self.assertEqual(payload.get("group_id"), group_id)
        usernames = {
            (user or {}).get("username")
            for user in payload.get("online_users", [])
        }
        self.assertIn("alice", usernames)
        self.assertIn("bob", usernames)

    def test_group_presence_changed_is_broadcast_to_group_members(self):
        group_id = self._create_group(name="group-presence-updates")
        alice = self._connect(self.alice_token)
        alice.get_received()

        bob = self._connect(self.bob_token)
        online_events = [
            event
            for event in alice.get_received()
            if event["name"] == "group_presence_changed"
        ]
        self.assertTrue(
            any(
                event["args"][0].get("group_id") == group_id
                and event["args"][0].get("online") is True
                and (event["args"][0].get("user") or {}).get("username") == "bob"
                for event in online_events
            )
        )

        bob.disconnect()
        offline_events = [
            event
            for event in alice.get_received()
            if event["name"] == "group_presence_changed"
        ]
        self.assertTrue(
            any(
                event["args"][0].get("group_id") == group_id
                and event["args"][0].get("online") is False
                and (event["args"][0].get("user") or {}).get("username") == "bob"
                for event in offline_events
            )
        )

    def test_group_online_users_http_endpoint_returns_online_members(self):
        group_id = self._create_group(name="group-online-http")
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        http_client = self.app.test_client()
        response = http_client.get(
            f"/api/groups/{group_id}/online-users",
            headers=self._auth_headers(self.alice_token),
        )
        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertEqual(payload.get("group_id"), group_id)
        usernames = {
            (user or {}).get("username")
            for user in payload.get("online_users", [])
        }
        self.assertIn("alice", usernames)
        self.assertIn("bob", usernames)

    def test_group_typing_event_is_broadcast_to_other_members(self):
        group_id = self._create_group(name="group-typing")
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        alice.emit("group_typing", {"group_id": group_id, "is_typing": True})
        bob_events = [event for event in bob.get_received() if event["name"] == "group_typing"]
        self.assertEqual(len(bob_events), 1)
        payload = bob_events[0]["args"][0]
        self.assertEqual(payload.get("group_id"), group_id)
        self.assertTrue(payload.get("is_typing"))
        self.assertEqual((payload.get("user") or {}).get("username"), "alice")

        alice_events = [event for event in alice.get_received() if event["name"] == "group_typing"]
        self.assertEqual(len(alice_events), 0)

        alice.emit("group_typing", {"group_id": group_id, "is_typing": False})
        bob_stop_events = [event for event in bob.get_received() if event["name"] == "group_typing"]
        self.assertEqual(len(bob_stop_events), 1)
        self.assertFalse(bob_stop_events[0]["args"][0].get("is_typing"))

    def test_private_delete_for_me_is_persisted_in_history(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {"to": "bob", "message": "enc-msg-delete-for-me", "encrypted_key": "key-delete-for-me"},
        )
        alice_events = alice.get_received()
        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]
        bob.get_received()

        bob.emit(
            "delete_message_for_me",
            {"chat_id": "alice", "message_id": message_id},
        )
        bob_delete_events = bob.get_received()
        self.assertTrue(
            any(event["name"] == "message_deleted_for_me" for event in bob_delete_events)
        )

        http_client = self.app.test_client()
        bob_history_resp = http_client.get(
            "/api/messages/history/private/alice",
            headers=self._auth_headers(self.bob_token),
        )
        self.assertEqual(bob_history_resp.status_code, 200)
        bob_history_ids = {
            (message or {}).get("message_id")
            for message in bob_history_resp.get_json().get("messages", [])
        }
        self.assertNotIn(message_id, bob_history_ids)

        alice_history_resp = http_client.get(
            "/api/messages/history/private/bob",
            headers=self._auth_headers(self.alice_token),
        )
        self.assertEqual(alice_history_resp.status_code, 200)
        alice_history_ids = {
            (message or {}).get("message_id")
            for message in alice_history_resp.get_json().get("messages", [])
        }
        self.assertIn(message_id, alice_history_ids)

    def test_group_delete_for_me_is_persisted_in_history(self):
        group_id = self._create_group(name="group-delete-for-me")
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-group-delete-for-me",
                "encrypted_keys": {"alice": "alice-key", "bob": "bob-key"},
            },
        )
        alice_events = alice.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]
        bob.get_received()

        bob.emit(
            "delete_group_message_for_me",
            {"group_id": group_id, "message_id": message_id},
        )
        bob_delete_events = bob.get_received()
        self.assertTrue(
            any(event["name"] == "group_message_deleted_for_me" for event in bob_delete_events)
        )

        http_client = self.app.test_client()
        bob_history_resp = http_client.get(
            f"/api/messages/history/group/{group_id}",
            headers=self._auth_headers(self.bob_token),
        )
        self.assertEqual(bob_history_resp.status_code, 200)
        bob_history_ids = {
            (message or {}).get("message_id")
            for message in bob_history_resp.get_json().get("messages", [])
        }
        self.assertNotIn(message_id, bob_history_ids)

        alice_history_resp = http_client.get(
            f"/api/messages/history/group/{group_id}",
            headers=self._auth_headers(self.alice_token),
        )
        self.assertEqual(alice_history_resp.status_code, 200)
        alice_history_ids = {
            (message or {}).get("message_id")
            for message in alice_history_resp.get_json().get("messages", [])
        }
        self.assertIn(message_id, alice_history_ids)

    def test_private_reaction_is_broadcast_and_persisted_in_history(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_private_message(
            alice,
            {
                "to": "bob",
                "message": "enc-msg-react-private",
                "encrypted_key": "key-react-private",
            },
        )
        alice_events = alice.get_received()
        sent_events = [event for event in alice_events if event["name"] == "message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]
        bob.get_received()

        bob.emit("react_to_message", {"message_id": message_id, "emoji": "🔥"})
        bob_reaction_events = [
            event for event in bob.get_received() if event["name"] == "message_reaction_applied"
        ]
        self.assertEqual(len(bob_reaction_events), 1)
        self.assertEqual(
            bob_reaction_events[0]["args"][0].get("scope"),
            "private",
        )

        alice_updates = [
            event for event in alice.get_received() if event["name"] == "message_reaction_updated"
        ]
        self.assertEqual(len(alice_updates), 1)
        self.assertEqual(
            alice_updates[0]["args"][0].get("message_id"),
            message_id,
        )
        self.assertEqual(
            alice_updates[0]["args"][0].get("chat_id"),
            "bob",
        )
        reaction_map = {
            (item or {}).get("username"): (item or {}).get("emoji")
            for item in alice_updates[0]["args"][0].get("reactions", [])
        }
        self.assertEqual(reaction_map.get("bob"), "🔥")

        http_client = self.app.test_client()
        history_resp = http_client.get(
            "/api/messages/history/private/alice",
            headers=self._auth_headers(self.bob_token),
        )
        self.assertEqual(history_resp.status_code, 200)
        target = next(
            (
                message
                for message in history_resp.get_json().get("messages", [])
                if (message or {}).get("message_id") == message_id
            ),
            None,
        )
        self.assertIsNotNone(target)
        stored_reactions = {
            (item or {}).get("username"): (item or {}).get("emoji")
            for item in (target or {}).get("reactions", [])
        }
        self.assertEqual(stored_reactions.get("bob"), "🔥")

    def test_group_reaction_is_broadcast_and_persisted_in_history(self):
        group_id = self._create_group(name="group-reaction")
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        alice.get_received()
        bob.get_received()

        self._emit_group_message(
            alice,
            {
                "group_id": group_id,
                "message": "enc-msg-react-group",
                "encrypted_keys": {"alice": "alice-key", "bob": "bob-key"},
            },
        )
        alice_events = alice.get_received()
        sent_events = [event for event in alice_events if event["name"] == "group_message_sent"]
        self.assertEqual(len(sent_events), 1)
        message_id = sent_events[0]["args"][0]["message_id"]
        bob.get_received()

        bob.emit("react_to_message", {"message_id": message_id, "emoji": "👍"})

        alice_updates = [
            event for event in alice.get_received() if event["name"] == "message_reaction_updated"
        ]
        self.assertEqual(len(alice_updates), 1)
        payload = alice_updates[0]["args"][0]
        self.assertEqual(payload.get("scope"), "group")
        self.assertEqual(payload.get("group_id"), group_id)
        self.assertEqual(payload.get("message_id"), message_id)
        reaction_map = {
            (item or {}).get("username"): (item or {}).get("emoji")
            for item in payload.get("reactions", [])
        }
        self.assertEqual(reaction_map.get("bob"), "👍")

        http_client = self.app.test_client()
        history_resp = http_client.get(
            f"/api/messages/history/group/{group_id}",
            headers=self._auth_headers(self.bob_token),
        )
        self.assertEqual(history_resp.status_code, 200)
        target = next(
            (
                message
                for message in history_resp.get_json().get("messages", [])
                if (message or {}).get("message_id") == message_id
            ),
            None,
        )
        self.assertIsNotNone(target)
        stored_reactions = {
            (item or {}).get("username"): (item or {}).get("emoji")
            for item in (target or {}).get("reactions", [])
        }
        self.assertEqual(stored_reactions.get("bob"), "👍")

    def test_private_delete_for_everyone_rejects_unknown_message_id(self):
        alice = self._connect(self.alice_token)
        alice.get_received()

        alice.emit(
            "delete_message",
            {"chat_id": "bob", "message_id": "missing-message-id"},
        )
        error_events = [event for event in alice.get_received() if event["name"] == "message_error"]
        self.assertEqual(len(error_events), 1)
        self.assertIn("message not found", error_events[0]["args"][0].get("error", "").lower())

    def test_blocked_user_cannot_send_message_and_receives_block_event(self):
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)

        alice.get_received()
        bob.get_received()

        client = self.app.test_client()
        block_response = client.post(
            "/api/blocks/bob",
            headers={"Authorization": f"Bearer {self.alice_token}"},
        )
        self.assertEqual(block_response.status_code, 201)

        bob_events = bob.get_received()
        blocked_events = [event for event in bob_events if event["name"] == "chat_blocked"]
        self.assertEqual(len(blocked_events), 1)
        blocked_payload = blocked_events[0]["args"][0]
        self.assertEqual(blocked_payload["blocked_by"], "alice")
        self.assertEqual(blocked_payload["chat_id"], "alice")

        self._emit_private_message(
            bob,
            {"to": "alice", "message": "enc-msg-blocked", "encrypted_key": "key-blocked"},
        )
        bob_send_events = bob.get_received()
        message_errors = [event for event in bob_send_events if event["name"] == "message_error"]
        self.assertEqual(len(message_errors), 1)
        error_payload = message_errors[0]["args"][0]
        self.assertEqual(error_payload["code"], "blocked")

        alice_events = alice.get_received()
        self.assertFalse(any(event["name"] == "new_message" for event in alice_events))


if __name__ == "__main__":
    unittest.main()


class DurableMessagingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        TestSocketMessageFlow.setUpClass.__func__(cls)
        cls.app.config["DURABLE_MESSAGING"] = True

    @classmethod
    def tearDownClass(cls):
        TestSocketMessageFlow.tearDownClass.__func__(cls)

    _connect = TestSocketMessageFlow._connect
    _create_group = TestSocketMessageFlow._create_group
    tearDown = TestSocketMessageFlow.tearDown

    def setUp(self):
        TestSocketMessageFlow.setUp(self)
        from app.models.chat_message_model import MessageDispatch
        with self.app.app_context():
            MessageDispatch.query.delete()
            self.db.session.commit()

    def test_group_notification_multicast_preserves_individual_delivery_and_audience(self):
        from app.services import durable_messaging as delivery
        from app.models.group_model import GroupMember
        from app.models.user_model import User
        gid = self._create_group()
        with self.app.app_context():
            carol = User.query.filter_by(username="carol").one()
            self.db.session.add(GroupMember(group_id=gid, user_id=carol.id))
            self.db.session.commit()
        clients = [self._connect(token) for token in (self.alice_token, self.bob_token, self.carol_token)]
        for client in clients:
            client.get_received()
        with self.app.app_context(), patch.object(delivery, "_push"):
            payload = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b", "carol": "c"}, client_message_id="multicast")
            delivery.accept(payload)
            delivery._group(payload["message_id"], lambda: True)
        for client, key in zip(clients, (None, "b", "c")):
            events = [event for event in client.get_received() if event["name"] in ("new_group_message", "new_notification")]
            if key is None:
                self.assertEqual(events, [])
                continue
            self.assertEqual([event["name"] for event in events], ["new_group_message", "new_notification"])
            self.assertEqual(events[0]["args"][0]["encrypted_key"], key)
            self.assertEqual(events[1]["args"][0]["message_id"], payload["message_id"])

    def test_slow_group_publish_releases_batch_and_rechecks_remaining_recipients(self):
        from app.services import durable_messaging as delivery
        from app.models.group_model import GroupMember
        from app.models.user_model import User
        from app.models.chat_message_model import GroupMessageRecipient
        gid = self._create_group()
        with self.app.app_context(), patch.object(delivery, "_push"), patch.object(
                delivery, "_GROUP_PUBLICATION_SECONDS", 0), patch.object(delivery.socketio, "emit") as emit:
            carol = User.query.filter_by(username="carol").one()
            self.db.session.add(GroupMember(group_id=gid, user_id=carol.id))
            self.db.session.commit()
            for hide in (False, True):
                payload = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                    encrypted_keys={"alice": "a", "bob": "b", "carol": "c"},
                    client_message_id=f"budget-{hide}")
                delivery.accept(payload)
                mid = payload["message_id"]
                calls = []
                def renew():
                    calls.append(len(emit.call_args_list))
                    if hide and len(calls) == 2:
                        later = GroupMessageRecipient.query.filter_by(message_id=mid).order_by(
                            GroupMessageRecipient.id.desc()).first()
                        later.delivered_at = datetime.utcnow()
                        self.db.session.commit()
                    return True
                emit.reset_mock()
                delivery._group(mid, renew)
                self.assertEqual(calls, [0, 2] if hide else [0, 2, 4])
                rooms = [c.kwargs["room"] for c in emit.call_args_list if c.args[0] == "new_group_message"]
                self.assertEqual(len(set(rooms)), 1 if hide else 2)

    def test_group_expiry_during_publish_suppresses_notification_and_push(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import GroupMessage
        gid = self._create_group()
        with self.app.app_context(), patch.object(delivery, "_push") as push:
            payload = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="expiry-during-publish")
            delivery.accept(payload)
            now = datetime.utcnow()
            GroupMessage.query.filter_by(message_id=payload["message_id"]).one().expires_at = now + timedelta(minutes=1)
            self.db.session.commit()
            with patch.object(delivery, "datetime", wraps=datetime) as clock, patch.object(
                    delivery.socketio, "emit") as emit:
                clock.utcnow.return_value = now
                def expire(*args, **kwargs):
                    clock.utcnow.return_value = now + timedelta(minutes=2)
                emit.side_effect = expire
                delivery._group(payload["message_id"], lambda: True)
                self.assertEqual([c.args[0] for c in emit.call_args_list], ["new_group_message"])
                push.assert_not_called()

    def test_final_fanout_rechecks_visibility_after_provider_staging(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import (PrivateMessage, PrivateMessageUserDelete,
            GroupMessage, GroupMessageUserDelete, GroupMessageRecipient)
        gid = self._create_group()
        with self.app.app_context(), patch.object(delivery, "_push") as push, \
                patch.object(delivery.socketio, "emit") as emit:
            for scope in ("private", "group"):
                for action in ("local", "global", "delivered", "expired"):
                    if scope == "private" and action == "expired":
                        continue
                    with self.subTest(scope=scope, action=action):
                        if scope == "group":
                            payload = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id=action)
                            delivery.accept(payload)
                        else:
                            payload = delivery.repo.build_message_payload("alice", "cipher", "key", client_message_id=action)
                            delivery.accept(payload, recipient="bob")
                        def intervene(mid, timestamp, names):
                            private = scope == "private"
                            model = PrivateMessage if private else GroupMessage
                            row = model.query.filter_by(message_id=mid).one()
                            if action == "local":
                                deletion = PrivateMessageUserDelete if private else GroupMessageUserDelete
                                self.db.session.add(deletion(message_id=mid, username="bob",
                                    **({} if private else {"group_id": gid})))
                            elif action == "global":
                                row.deleted_for_everyone = True
                            elif action == "expired":
                                row.expires_at = datetime.utcnow() - timedelta(seconds=1)
                            else:
                                target = row if private else GroupMessageRecipient.query.filter_by(message_id=mid).one()
                                target.delivered_at = datetime.utcnow()
                            return False
                        emit.reset_mock()
                        with patch.object(delivery.message_push, "stage", side_effect=intervene) as stage:
                            self.assertEqual(delivery.drain(), 1)
                            stage.assert_called_once()
                        self.assertEqual(delivery.dispatch_health()["pending"], 0)
                        self.assertFalse(any(c.args[0] in ("new_message", "new_group_message", "new_notification")
                                             for c in emit.call_args_list))
                        push.assert_not_called()

    def test_durable_deletions_are_scoped_replayable_and_do_not_fake_delivery(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import GroupMessage, GroupMessageRecipient, PrivateMessageUserDelete
        gid = self._create_group()
        alice, bob = self._connect(self.alice_token), self._connect(self.bob_token)
        with self.app.app_context():
            group = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="op")
            delivery.accept(group)
            private = delivery.repo.build_message_payload("alice", "cipher", "key", client_message_id="op")
            delivery.accept(private, recipient="bob")
        bob.get_received()
        body = dict(group_id=gid, message_id=group["message_id"])
        bob.emit("delete_group_message", body)
        error = next(e["args"][0] for e in bob.get_received() if e["name"] == "message_error")
        self.assertEqual(error["code"], "delete_forbidden")
        self.assertEqual(error["operation"], "delete_group_message")
        self.assertEqual(error["message_id"], body["message_id"])
        self.assertEqual(error["group_id"], gid)
        alice.get_received()
        with patch.object(self.socket_events.message_service, "queue_message_deletion_event",
                          side_effect=ConnectionError):
            for _ in range(2):
                alice.emit("delete_group_message", body)
                self.assertIn("group_message_delete_confirmed", [e["name"] for e in alice.get_received()])
                bob.emit("delete_message_for_me", dict(chat_id="alice", message_id=private["message_id"]))
                self.assertIn("message_delete_for_me_confirmed", [e["name"] for e in bob.get_received()])
        with self.app.app_context():
            self.assertTrue(GroupMessage.query.filter_by(message_id=body["message_id"]).one().deleted_for_everyone)
            self.assertIsNone(GroupMessageRecipient.query.filter_by(message_id=body["message_id"]).one().delivered_at)
            self.assertEqual(PrivateMessageUserDelete.query.filter_by(message_id=private["message_id"]).count(), 1)

    def test_story_mention_joins_outer_transaction_and_reply_reuses_operation(self):
        from types import SimpleNamespace
        from app.models.chat_message_model import MessageDispatch, PrivateMessage
        from app.models.user_model import User
        from app.services import story_service
        with self.app.app_context():
            sender = User.query.filter_by(username="alice").one()
            recipient = User.query.filter_by(username="bob").one()
            story = SimpleNamespace(id=12, media_type="image", media_url="/fixture")
            params = dict(sender=sender, recipient=recipient, story=story)
            story_service._send_story_mention_dm(**params)
            self.assertEqual(MessageDispatch.query.count(), 1)
            self.db.session.rollback()
            self.assertEqual(MessageDispatch.query.count(), 0)
            self.assertEqual(PrivateMessage.query.count(), 0)
            story_service._send_story_mention_dm(**params)
            self.db.session.commit()
            from app.models.story_model import Story
            from app.models.follow_model import Follow
            params["story"] = Story(id=story.id, user_id=recipient.id, media_type=story.media_type,
                                    media_url=story.media_url, expires_at=datetime.utcnow() + timedelta(days=1))
            self.db.session.add_all([params["story"], Follow(follower_id=sender.id, following_id=recipient.id)])
            self.db.session.commit()
            first, created = story_service._send_story_reply_dm(**params, reply_text="reply", operation_id="same")
            self.assertTrue(created)
            again, created = story_service._send_story_reply_dm(**params, reply_text="reply", operation_id="same")
            self.assertFalse(created)
            self.assertEqual(first["message_id"], again["message_id"])
            self.assertEqual(MessageDispatch.query.count(), 2)
            self.assertEqual(PrivateMessage.query.count(), 2)

    def test_new_dispatch_cannot_overwrite_canonical_history_after_job_retention(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import GroupMessage, PrivateMessage, MessageDispatch
        from sqlalchemy.exc import IntegrityError
        gid = self._create_group()
        with self.app.app_context():
            # Legacy history has no dispatch row to catch an accidental ID collision.
            private = delivery.repo.build_message_payload("alice", "fixture", "key", client_message_id="old")
            group = delivery.repo.build_group_message_payload("alice", gid, "fixture",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="old")
            delivery.repo._upsert_private_message(private, "bob")
            delivery.repo._upsert_group_message(group, gid)
            for original, model, recipient in ((private, PrivateMessage, "bob"), (group, GroupMessage, None)):
                with self.assertRaises(IntegrityError):
                    delivery.accept(dict(original, client_message_id="new"), recipient=recipient)
                row = model.query.filter_by(message_id=original["message_id"]).one()
                self.assertEqual(row.client_message_id, "old")
                self.assertEqual(MessageDispatch.query.count(), 0)
                canonical, created = delivery.accept(original, recipient=recipient)
                self.assertFalse(created)
                self.assertEqual(canonical["message_id"], original["message_id"])

    def test_private_acceptance_rechecks_identity_blocks_and_duplicate_owner(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import PrivateMessage, MessageDispatch
        from app.models.user_model import User
        from app.models.block_model import Block
        with self.app.app_context():
            alice = User.query.filter_by(username="alice").one()
            bob = User.query.filter_by(username="bob").one()
            original = alice.created_at
            payload = delivery.repo.build_message_payload("alice", "cipher", "key", client_message_id="repeat")
            with self.assertRaises(PermissionError):
                delivery.accept(payload, recipient="bob", sender_incarnation="retired")
            with self.assertRaises(ValueError):
                delivery.accept(payload, recipient="bob", recipient_incarnation="retired")
            accepted, created = delivery.accept(payload, recipient="bob", sender_incarnation=original.isoformat())
            self.assertTrue(created)
            block = Block(blocker_id=bob.id, blocked_id=alice.id)
            self.db.session.add(block)
            self.db.session.commit()
            try:
                retry, created = delivery.accept(payload, recipient="bob", sender_key="outdated")
                self.assertFalse(created)
                self.assertEqual(accepted["message_id"], retry["message_id"])
                with self.assertRaises(PermissionError):
                    delivery.accept(dict(payload, client_message_id="different"), recipient="bob")
                alice.created_at = datetime.utcnow() + timedelta(seconds=1)
                self.db.session.commit()
                with self.assertRaises(PermissionError):
                    delivery.accept(payload, recipient="bob")
                self.assertEqual(PrivateMessage.query.count(), 1)
                self.assertEqual(MessageDispatch.query.count(), 1)
            finally:
                alice.created_at = original
                self.db.session.delete(block)
                self.db.session.commit()

    def test_bound_send_rejects_replacement_and_reconciles_without_resending(self):
        from app.services.policy_service import recipient_binding, messaging_account
        from app.models.user_model import User
        from app.models.chat_message_model import PrivateMessage, MessageDispatch
        alice = self._connect(self.alice_token)
        alice.get_received()
        def submit(data, event="send_bound_message"):
            alice.emit(event, data)
            result, = [e["args"][0] for e in alice.get_received()
                       if e["name"] in ("message_error", "message_sent")]
            return result
        with self.app.app_context():
            users = {u.username: u for u in User.query.all()}
            binding = recipient_binding(users["bob"])
            self.assertNotEqual(binding, messaging_account(users["bob"]))
            body = dict(to="bob", message="cipher", encrypted_key="wrapped", client_message_id="bound",
                        sender_public_key=users["alice"].public_key, recipient_binding=binding,
                        recipient_public_key=users["bob"].public_key)
        with patch.dict(self.app.config, DURABLE_MESSAGING=False):
            self.assertEqual(submit(body)["code"], "bound_messaging_unavailable")
            with self.app.app_context():
                self.assertEqual(PrivateMessage.query.count(), 0)
                self.assertEqual(MessageDispatch.query.count(), 0)
        stale = submit(dict(body, recipient_public_key="old", wire_id="prepared-1"))
        self.assertEqual((stale["code"], stale["wire_id"]), ("stale_recipient_key", "prepared-1"))
        mid = submit(body)["message_id"]
        self._replace_bob()
        self.assertEqual(submit(body)["message_id"], mid)
        probe = dict(to="bob", client_message_id="bound", reconcile_only=True)
        self.assertEqual(submit(probe)["message_id"], mid)
        self.assertEqual(submit(dict(probe, client_message_id="unknown"))["code"], "recipient_unverified")
        for event in ("send_bound_message", "send_message"):
            self.assertEqual(submit(dict(body, client_message_id="new"), event)["code"], "recipient_changed")
        with patch.dict(self.app.config, DURABLE_MESSAGING=False):
            with patch("app.repositories.message_repository.get_message_reactions", side_effect=AssertionError):
                for request_body in (probe, body):
                    ack = submit(request_body)
                    self.assertEqual(ack["message_id"], mid)
                    self.assertEqual(set(ack), {"message_id", "client_message_id", "to", "timestamp", "type"})
            self.assertEqual(submit(dict(probe, to="carol"))["code"], "recipient_unverified")
            legacy = dict(to="bob", message="cipher", encrypted_key="wrapped", client_message_id="probe",
                          reconcile_only=True)
            self.assertEqual(submit(legacy, "send_message")["code"], "recipient_unverified")
            self.assertEqual(submit(dict(body, client_message_id="rollback"))["code"], "bound_messaging_unavailable")
        with self.app.app_context():
            self.assertEqual(PrivateMessage.query.count(), 1)
            self.assertEqual(MessageDispatch.query.count(), 1)

    def test_recipient_rotation_rejects_stale_wire_but_reconciles_committed_retry(self):
        from app.models.chat_message_model import PrivateMessage, MessageDispatch
        from app.models.user_model import User
        alice = self._connect(self.alice_token)
        alice.get_received()
        with self.app.app_context():
            users = {u.username: u.public_key for u in User.query.all()}
        body = dict(to="bob", message="cipher", encrypted_key="wrapped", client_message_id="rotate",
                    sender_public_key=users["alice"], recipient_public_key=users["carol"])
        alice.emit("send_message", body)
        error, = [e["args"][0] for e in alice.get_received() if e["name"] == "message_error"]
        self.assertEqual((error["code"], error["to"], error["client_message_id"]),
                         ("stale_recipient_key", "bob", "rotate"))
        with self.app.app_context():
            self.assertEqual(PrivateMessage.query.count(), 0)
            self.assertEqual(MessageDispatch.query.count(), 0)
        body["recipient_public_key"] = users["bob"]
        alice.emit("send_message", body)
        ack, = [e["args"][0] for e in alice.get_received() if e["name"] == "message_sent"]
        # Simulate the original wire arriving after a new key was registered.
        body["recipient_public_key"] = users["carol"]
        alice.emit("send_message", body)
        retry, = [e["args"][0] for e in alice.get_received() if e["name"] == "message_sent"]
        self.assertEqual(ack["message_id"], retry["message_id"])
        with self.app.app_context():
            self.assertEqual(PrivateMessage.query.count(), 1)
            self.assertEqual(MessageDispatch.query.count(), 1)

    def _room(self, name):
        from app.services.policy_service import messaging_room
        from app.models.user_model import User
        room = messaging_room(User.query.filter_by(username=name).one())
        self.assertGreater(len(room), 80)
        return room

    def _replace_bob(self):
        from app.models.user_model import User
        stale = self._connect(self.bob_token)
        with self.app.app_context():
            bob = User.query.filter_by(username="bob").one()
            original = bob.created_at
            bob.created_at = datetime.utcnow()
            self.db.session.commit()
            def restore():
                with self.app.app_context():
                    User.query.filter_by(username="bob").update({"created_at": original})
                    self.db.session.commit()
            self.addCleanup(restore)
            token = self.auth_service.login("bob", "pass123")["access_token"]
        return stale, self._connect(token)

    def test_rollback_inboxes_and_history_exclude_previous_lifetimes(self):
        from app.services import durable_messaging as delivery
        from app.models.user_model import User
        from app.models.chat_message_model import PrivateMessage, GroupMessage, GroupMessageRecipient
        repo = delivery.repo
        gid = self._create_group()
        with self.app.app_context():
            private = repo.build_message_payload("alice", "cipher", "key", client_message_id="before")
            delivery.accept(private, recipient="bob")
            group = repo.build_group_message_payload("alice", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="before")
            delivery.accept(group)
            bob = User.query.filter_by(username="bob").one()
            original = bob.created_at
            with patch.dict(self.app.config, DURABLE_MESSAGING=False):
                try:
                    bob.created_at = datetime.utcnow() + timedelta(seconds=1)
                    self.db.session.commit()
                    self.assertEqual(repo.get_pending_count("bob"), 0)
                    self.assertEqual(repo.get_private_unread_summary("bob"), {})
                    self.assertEqual(repo.peek_messages_batch("bob"), [])
                    self.assertEqual(repo.get_private_message_history("alice", "bob")["messages"], [])
                    self.assertEqual(repo.get_group_pending_count("bob", gid), 0)
                    self.assertEqual(repo.peek_group_messages_for_user("bob", gid), [])
                    self.assertEqual(repo.get_group_message_history(gid, "bob")["messages"], [])
                finally:
                    bob.created_at = original
                    self.db.session.commit()
                self.assertEqual(repo.get_pending_count("bob"), 1)
                self.assertEqual(repo.get_group_pending_count("bob", gid), 1)
                PrivateMessage.query.one().delivered_at = datetime.utcnow()
                GroupMessageRecipient.query.one().delivered_at = datetime.utcnow()
                self.db.session.commit()
                for hydrate, payload in ((lambda: repo._hydrate_private_pending_from_redis("bob"), private),
                                         (lambda: repo._hydrate_group_pending_from_redis("bob", gid), group)):
                    with patch.object(repo, "_ordered_messages_from_index", return_value=[
                            dict(payload, message="stale"), dict(payload, message_id="unknown", timestamp="invalid")]):
                        hydrate()
                self.assertTrue(PrivateMessage.query.one().encrypted_message == "cipher")
                self.assertTrue(GroupMessage.query.one().encrypted_message == "cipher")

    def test_legacy_offline_lists_stay_isolated_after_deletion(self):
        from app.services import policy_service, durable_messaging as delivery
        from app.models.policy_model import DeletedAccount
        with self.app.app_context():
            digest = policy_service.account_digest("bob")
            self.db.session.add(DeletedAccount(account_digest=digest, revoked_through=1))
            self.db.session.commit()
            try:
                delivery.repo.queue_message_deletion_event("bob", "message_seen", {"message_id": "unverified"})
                delivery.repo.queue_message_deletion_event(self._room("bob"), "message_seen", {"message_id": "verified"})
                current = self._connect(self.bob_token)
                self.assertEqual([e["args"][0]["message_id"] for e in current.get_received()
                                  if e["name"] == "message_seen"], ["verified"])
                self.assertEqual(self.fake_redis.llen("message_delete_events:bob"), 1)
            finally:
                DeletedAccount.query.filter_by(account_digest=digest).delete()
                self.db.session.commit()

    def test_unflagged_receipts_reactions_and_deletions_use_account_rooms(self):
        gid = self._create_group()
        stale, current = self._replace_bob()
        alice = self._connect(self.alice_token)
        with patch.dict(self.app.config, DURABLE_MESSAGING=False):
            current.emit("send_message", dict(to="alice", message="cipher", encrypted_key="k",
                         client_message_id="rollback-private"))
            current.emit("send_group_message", dict(group_id=gid, message="cipher",
                         encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="rollback-group"))
            ids = {e["name"]: e["args"][0]["message_id"] for e in current.get_received()
                   if e["name"] in ("message_sent", "group_message_sent")}
            private, group = ids["message_sent"], ids["group_message_sent"]
            stale.get_received()
            alice.emit("ack_messages", dict(chat_id="bob", message_ids=[private]))
            alice.emit("mark_read_messages", dict(chat_id="bob", message_ids=[private]))
            alice.emit("mark_read_group_messages", dict(group_id=gid, message_ids=[group]))
            for mid in (private, group):
                alice.emit("react_to_message", dict(message_id=mid, emoji="👍"))
            current.emit("delete_message", dict(chat_id="alice", message_id=private))
            current.emit("delete_group_message", dict(group_id=gid, message_id=group))
            self.assertEqual([e["name"] for e in stale.get_received()], [])
            self.assertCountEqual([e["name"] for e in current.get_received()], [
                "message_delivered", "message_seen", "group_message_delivered", "group_message_seen",
                "message_reaction_updated", "message_reaction_updated", "message_deleted",
                "group_message_deleted", "message_delete_confirmed", "group_message_delete_confirmed"])
            self.assertEqual(self.fake_redis.llen("message_delete_events:bob"), 0)

    def test_rollback_new_sends_exclude_retired_same_name_sockets(self):
        with patch.dict(self.app.config, DURABLE_MESSAGING=False):
            gid = self._create_group()
            stale, current = self._replace_bob()
            alice = self._connect(self.alice_token)
            for client in (stale, current, alice):
                client.get_received()
            alice.emit("send_message", dict(to="bob", message="cipher", encrypted_key="k",
                       client_message_id="rollback-private"))
            alice.emit("send_group_message", dict(group_id=gid, message="cipher",
                       encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="rollback-group"))
            protected = {"new_message", "contacts_updated", "new_group_message", "new_notification"}
            self.assertTrue(stale.is_connected())
            self.assertFalse([e for e in stale.get_received() if e["name"] in protected])
            self.assertCountEqual([e["name"] for e in current.get_received() if e["name"] in protected], protected)

    def test_realtime_isolates_simultaneous_incarnations_even_during_drain(self):
        from app.services import durable_messaging as delivery
        stale, current = self._replace_bob()
        gid = self._create_group()
        for client in (stale, current):
            client.get_received()
        with self.app.app_context():
            private, _ = self.message_service.send_message_with_status(
                "alice", "bob", "body", "key", client_message_id="private")
            group = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="group")
            delivery.accept(group)
            with patch.dict(self.app.config, DURABLE_MESSAGING=False):
                self.assertEqual(delivery.drain(), 2)
                self.assertEqual(delivery.dispatch_health()["pending"], 0)
        self.assertTrue(stale.is_connected())
        self.assertEqual([e["name"] for e in stale.get_received()], [])
        events = current.get_received()
        self.assertCountEqual([e["name"] for e in events],
            ["new_message", "new_group_message", "new_notification", "contacts_updated"])
        for event in events:
            if event["name"] != "contacts_updated":
                expected = private if event["name"] == "new_message" else group
                self.assertEqual(event["args"][0]["message_id"], expected["message_id"])

    def test_retired_socket_cannot_fetch_pending_group_via_legacy_join(self):
        from app.services import durable_messaging as delivery
        stale, current = self._replace_bob()
        gid = self._create_group()
        with self.app.app_context():
            group = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="group")
            delivery.accept(group)
        stale.get_received()
        current.get_received()
        stale.emit("join_group", dict(group_id=gid))
        error, = stale.get_received()
        self.assertEqual(error["args"][0]["code"], "account_unavailable")
        current.emit("join_group", dict(group_id=gid))
        self.assertIn("pending_group_messages", [event["name"] for event in current.get_received()])

    def test_legacy_receipts_respect_sender_incarnation_scope_and_replay(self):
        from app.services import durable_messaging as delivery
        stale, current = self._replace_bob()
        alice = self._connect(self.alice_token)
        gid = self._create_group()
        with self.app.app_context():
            private, _ = self.message_service.send_message_with_status(
                "bob", "alice", "body", "key", client_message_id="private")
            group = delivery.repo.build_group_message_payload("bob", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="group")
            delivery.accept(group)
        ids = [private["message_id"], group["message_id"]]
        for client in (stale, current, alice):
            client.get_received()
        for _ in range(2):
            alice.emit("ack_messages", dict(chat_id="bob", message_ids=ids))
            alice.emit("mark_read_messages", dict(chat_id="bob", message_ids=ids))
            alice.emit("mark_read_group_messages", dict(group_id=gid, message_ids=ids))
        self.assertEqual(stale.get_received(), [])
        events = current.get_received()
        self.assertCountEqual([e["name"] for e in events], [
            "message_delivered", "message_seen", "group_message_delivered", "group_message_seen"])
        for event in events:
            self.assertEqual(event["args"][0]["message_id"], ids[int(event["name"].startswith("group_"))])
        confirmations = [e["args"][0]["marked"] for e in alice.get_received() if e["name"] == "group_read_confirmed"]
        self.assertEqual(confirmations, [1, 0])

    def test_reactions_do_not_follow_a_reused_username(self):
        from app.services import durable_messaging as delivery
        from app.models.user_model import User
        from app.models.chat_message_model import MessageReaction
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        with self.app.app_context():
            row, _ = self.message_service.send_message_with_status(
                "alice", "bob", "body", "key", client_message_id="op")
            mid = row["message_id"]
            bob.emit("react_to_message", dict(message_id=mid, emoji="👍"))
            alice.get_received()
            self.assertEqual(len(delivery.repo.get_message_reactions(mid)), 1)
            peer = User.query.filter_by(username="bob").one()
            original = peer.created_at
            try:
                peer.created_at = datetime.utcnow() + timedelta(seconds=1)
                self.db.session.commit()
                self.assertEqual(delivery.repo.get_message_reactions_bulk([mid]), {mid: []})
                self.assertEqual(delivery.repo.get_message_reactions(mid), [])
                alice.emit("react_to_message", dict(message_id=mid, emoji="👍"))
                self.assertIn("message_error", [e["name"] for e in alice.get_received()])
                self.assertEqual(MessageReaction.query.filter_by(message_id=mid).count(), 1)
            finally:
                peer.created_at = original
                self.db.session.commit()
            self.assertEqual(len(delivery.repo.get_message_reactions(mid)), 1)

    def test_receipts_reactions_and_tombstones_only_reach_current_sender(self):
        from app.services import durable_messaging as delivery
        stale, current = self._replace_bob()
        alice = self._connect(self.alice_token)
        gid = self._create_group()
        with self.app.app_context():
            private, _ = self.message_service.send_message_with_status(
                "bob", "alice", "body", "key", client_message_id="private")
            group = delivery.repo.build_group_message_payload("bob", gid, "cipher",
                encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="group")
            delivery.accept(group)
        ids = [private["message_id"], group["message_id"]]
        for client in (stale, current, alice):
            client.get_received()
        alice.emit("receipts_v2", dict(read=True, message_ids=ids))
        for mid in ids:
            alice.emit("react_to_message", dict(message_id=mid, emoji="👍"))
        current.emit("delete_message", dict(chat_id="alice", message_id=ids[0]))
        current.emit("delete_group_message", dict(group_id=gid, message_id=ids[1]))
        self.assertEqual([e["name"] for e in stale.get_received()], [])
        events = current.get_received()
        self.assertCountEqual([e["name"] for e in events], [
            "seen_messages_status", "group_seen_messages_status",
            "message_reaction_updated", "message_reaction_updated",
            "message_deleted", "group_message_deleted",
            "message_delete_confirmed", "group_message_delete_confirmed"])
        with self.app.app_context():
            self.assertEqual(delivery.repo.pop_message_deletion_events("bob"), [])
            self.assertCountEqual([event["payload"]["message_id"] for event in
                delivery.repo.pop_message_deletion_events(self._room("bob"))], ids)

    def test_contact_delta_excludes_unrequested_and_replaced_accounts_without_redis_history(self):
        from app.services import contact_service, durable_messaging as delivery
        from app.models.user_model import User
        with self.app.app_context(), patch.object(contact_service, "get_users_online_status", return_value={}), \
                patch.object(contact_service.notification_service, "get_unread_summary_map", side_effect=AssertionError), \
                patch.object(delivery.repo, "get_contact_timestamp_scores", side_effect=AssertionError):
            for sender in ("alice", "carol"):
                self.message_service.send_message_with_status(sender, "bob", "body", "key", client_message_id=sender)
            summary = delivery.repo.get_private_unread_summary("bob", contacts=["alice"])
            self.assertEqual(list(summary), ["alice"])
            contact, = contact_service.get_contacts_delta("bob", ["alice", "alice", "missing"])["contacts"]
            self.assertEqual(contact["username"], "alice")
            self.assertTrue(contact["has_message"])
            peer = User.query.filter_by(username="alice").one()
            original = peer.created_at
            try:
                peer.created_at = datetime.utcnow() + timedelta(seconds=1)
                self.db.session.commit()
                self.assertEqual(contact_service.get_contacts_delta("bob", ["alice"])["contacts"], [])
            finally:
                peer.created_at = original
                self.db.session.commit()

    def test_batched_group_refresh_fences_rearmed_rows_and_retries_broker_failure(self):
        from app.services import durable_messaging as delivery
        from app.services.dispatch_broker import BrokerPublishFailed
        from app.models.user_model import User
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish:
            refs = [delivery._group_refresh_ref(User.query.filter_by(username=name).one())
                    for name in ("alice", "bob")]
            def queue(selected):
                delivery._queue_refresh("group_read", selected, datetime.utcnow())
                self.db.session.commit()
            queue(refs)
            def rearm(*args, **kwargs):
                queue(refs[:1])
            publish.side_effect = rearm
            self.assertEqual(delivery.drain(), 2)
            publish.assert_called_once()
            self.assertEqual(publish.call_args.args, ("groups_updated", {}))
            self.assertCountEqual(publish.call_args.kwargs["room"], [self._room("alice"), self._room("bob")])
            self.assertEqual(delivery.dispatch_health()["pending"], 1)
            queue(refs)
            publish.side_effect = BrokerPublishFailed()
            self.assertEqual(delivery.drain(), 2)
            metrics = delivery.dispatch_health()
            self.assertEqual(metrics["broker_failures"], 2)
            self.assertEqual(metrics["pending_group_read"], 2)
            self.assertEqual(metrics["pending_private"], 0)
            self.assertEqual(metrics["pending_group"], 0)
            self.assertEqual(metrics["retrying"], metrics["pending"])
            self.assertEqual(delivery.drain(), 0)

    def test_group_read_invalidations_coalesce_retry_and_ignore_replacement_accounts(self):
        from app.services import durable_messaging as delivery
        from app.services.dispatch_broker import BrokerPublishFailed
        gid = self._create_group()
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish, patch.object(delivery, "_push"):
            ids = []
            for n in range(4):
                payload = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                    encrypted_keys={"alice": "a", "bob": "b"}, client_message_id=f"group-read-{n}")
                delivery.accept(payload)
                ids.append(payload["message_id"])
            self.assertEqual(delivery.drain(), 4)
            publish.reset_mock()
            for mid in ids[:2]:
                self.assertEqual(len(delivery.receipts("bob", [mid], True)), 1)
            first, = delivery.claim()
            self.assertEqual(len(delivery.receipts("bob", [ids[2]], True)), 1)
            self.assertFalse(delivery.process(*first))
            next_job, = delivery.claim()
            publish.side_effect = BrokerPublishFailed()
            self.assertFalse(delivery.process(*next_job))
            publish.reset_mock(side_effect=True)
            self.assertTrue(delivery.retry_failed(first[0]))
            self.assertEqual(delivery.drain(), 1)
            publish.assert_called_once_with("groups_updated", {}, room=self._room("bob"))
            self.assertEqual(delivery.receipts("bob", ids[:3], True), [])
            self.assertEqual(delivery.drain(), 0)
            self.assertEqual(len(delivery.receipts("bob", ids[3:], True)), 1)
        self._replace_bob()
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish:
            self.assertEqual(delivery.drain(), 1)
            publish.assert_not_called()

    def test_read_receipts_refresh_other_devices_without_replaying_messages(self):
        from app.services import durable_messaging as delivery
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish, patch.object(
                delivery, "_push") as push:
            ids = [self.message_service.send_message_with_status(
                "alice", "bob", "body", "key", client_message_id=f"read-{i}")[0]["message_id"]
                for i in range(3)]
            latest, _ = self.message_service.send_message_with_status(
                "bob", "alice", "body", "key", client_message_id="outgoing")
            self.assertEqual(delivery.drain(), 4)
            publish.reset_mock()
            push.reset_mock()
            self.assertEqual(len(delivery.receipts("bob", ids, False)), 3)
            self.assertEqual(delivery.drain(), 0)
            for batch, count in ((ids[:2], 1), (ids[2:], 0)):
                self.assertEqual(len(delivery.receipts("bob", batch, True)), len(batch))
                self.assertEqual(delivery.drain(), 1)
                updates = [call for call in publish.call_args_list if call.kwargs["room"] == self._room("bob")]
                self.assertEqual(len(updates), 1)
                self.assertEqual(updates[0].args[1]["unread_count"], count)
                self.assertEqual(updates[0].args[1]["timestamp"], latest["timestamp"])
                self.assertEqual({call.args[0] for call in publish.call_args_list}, {"contacts_updated"})
                push.assert_not_called()
                publish.reset_mock()
                self.assertEqual(delivery.receipts("bob", batch, True), [])
                self.assertEqual(delivery.drain(), 0)

    def test_read_fences_inflight_snapshot_and_rolls_back_with_dispatch_failure(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import PrivateMessage
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish:
            payload, _ = self.message_service.send_message_with_status(
                "alice", "bob", "body", "key", client_message_id="race")
            mid = payload["message_id"]
            old, = delivery.claim()
            with patch.object(delivery, "_refresh_read_contacts", side_effect=RuntimeError):
                with self.assertRaises(RuntimeError):
                    delivery.receipts("bob", [mid], True)
                self.db.session.rollback()
                self.assertIsNone(PrivateMessage.query.one().seen_at)
            self.assertEqual(len(delivery.receipts("bob", [mid], True)), 1)
            self.assertFalse(delivery.process(*old))
            self.assertEqual(delivery.drain(), 1)
            self.assertEqual({call.args[0] for call in publish.call_args_list}, {"contacts_updated"})
            self.assertEqual(delivery.dispatch_health()["pending"], 0)

    def test_batch_coalesces_contact_updates_without_coalescing_messages(self):
        from app.services import durable_messaging as delivery
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish:
            for index in range(4):
                sender, recipient = ("alice", "bob") if index < 3 else ("bob", "alice")
                last, _ = self.message_service.send_message_with_status(
                    sender, recipient, "body", "key", client_message_id=f"op-{index}")
            self.assertEqual(delivery.drain(), 4)
            self.assertEqual(sum(call.args[0] == "new_message" for call in publish.call_args_list), 4)
            updates = [call for call in publish.call_args_list if call.args[0] == "contacts_updated"]
            self.assertEqual(len(updates), 2)
            self.assertEqual({call.kwargs["room"]: call.args[1]["unread_count"] for call in updates},
                             {self._room("bob"): 3, self._room("alice"): 1})
            self.assertTrue(all(call.args[1]["timestamp"] == last["timestamp"] for call in updates))

    def test_typing_is_debounced_before_membership_work(self):
        from app.repositories import group_repository
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        bob.get_received()
        with patch.object(group_repository, "is_member", wraps=group_repository.is_member) as member:
            for _ in range(20):
                alice.emit("group_typing", {"group_id": gid, "is_typing": True})
            alice.emit("group_typing", {"group_id": gid, "is_typing": False})
            self.assertEqual(member.call_count, 2)
        events = [e["args"][0]["is_typing"] for e in bob.get_received() if e["name"] == "group_typing"]
        self.assertEqual(events, [True, False])

    def test_lost_ack_and_abandoned_lease(self):
        from app.models.chat_message_model import MessageDispatch, PrivateMessage
        from app.services import durable_messaging as delivery
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        bob.get_received()
        payload = dict(to="bob", message="cipher", encrypted_key="bob_key",
                       sender_encrypted_key="alice_key", client_message_id="op")
        mids = []
        for _ in range(2):
            alice.emit("send_message", payload)
            mids += [e["args"][0]["message_id"] for e in alice.get_received() if e["name"] == "message_sent"]
        self.assertEqual(len(mids), 2)
        self.assertEqual(mids[0], mids[1])
        self.assertFalse(any(e["name"] == "new_message" for e in bob.get_received()))
        with self.app.app_context():
            self.assertEqual(PrivateMessage.query.count(), 1)
            self.assertEqual(MessageDispatch.query.count(), 1)
            stale, = delivery.claim(seconds=-1)
            current, = delivery.claim()
            self.assertFalse(delivery.process(*stale))
            self.assertTrue(delivery.process(*current))
            self.assertEqual(delivery.claim(), [])
        event, = [e["args"][0] for e in bob.get_received() if e["name"] == "new_message"]
        self.assertNotIn("sender_encrypted_key", event)
        bob.emit("sync_private_chat_read_state", {"chat_id": "alice"})
        with self.app.app_context():
            self.assertIsNone(PrivateMessage.query.one().delivered_at)
        bob.emit("ack_messages", dict(chat_id="alice", message_ids=[mids[0]]))
        with self.app.app_context():
            row = PrivateMessage.query.one()
            self.assertIsNotNone(row.delivered_at)
            self.assertIsNone(row.seen_at)
            self.assertEqual(delivery.repo.get_private_unread_summary("bob")["alice"]["count"], 1)

    def test_dispatch_insert_failure_rolls_back_message(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import PrivateMessage, MessageDispatch
        from sqlalchemy import event
        def fail(*args):
            raise RuntimeError("injected")
        with self.app.app_context():
            event.listen(MessageDispatch, "before_insert", fail)
            try:
                with self.assertRaises(RuntimeError):
                    self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="op")
            finally:
                event.remove(MessageDispatch, "before_insert", fail)
            self.assertEqual(PrivateMessage.query.count(), 0)
            self.assertEqual(delivery.claim(), [])

    def test_sync_pressure_preserves_cursor_and_does_not_block_acceptance(self):
        from app import socket_events
        from app.services import message_sync
        from sqlalchemy.exc import TimeoutError as PoolTimeout
        bob = self._connect(self.bob_token)
        bob.get_received()
        def error():
            bob.emit("sync_v2", {"cursor": "saved"})
            event, = bob.get_received()
            return event["name"], event["args"][0]["code"]
        with patch.dict(self.app.config, MESSAGING_SYNC_V2=True, MESSAGING_SYNC_CONCURRENCY=1), \
                patch.object(socket_events, "_sync_active", {"occupied"}), \
                patch.object(message_sync, "page") as page:
            self.assertEqual(error(), ("sync_error_v2", "busy"))
            page.assert_not_called()
            bob.emit("send_message", dict(to="alice", message="cipher", encrypted_key="key",
                                          client_message_id="during-sync"))
            self.assertIn("message_sent", [e["name"] for e in bob.get_received()])
            socket_events._sync_active.clear()
            for failure, expected in ((PoolTimeout(), ("sync_error_v2", "busy")),
                                      (message_sync.SyncAccountUnavailable(), ("message_error", "account_unavailable"))):
                page.side_effect = failure
                self.assertEqual(error(), expected)
                self.assertFalse(socket_events._sync_active)
            page.side_effect = None
            page.return_value = dict(cursor="next", changes=[], has_more=False, version=2)
            bob.emit("sync_v2", {"cursor": "saved"})
            event, = bob.get_received()
            self.assertEqual(event["name"], "changes_v2")
            self.assertEqual(event["args"][0]["previous"], "saved")

    def test_v2_receipt_auth_checks_locked_account_before_terms(self):
        from app.models.chat_message_model import PrivateMessage
        from app.services import policy_service
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        bob.get_received()
        alice.emit("send_message", dict(to="bob", message="cipher", encrypted_key="key",
                                        client_message_id="receipt-policy"))
        mid, = [e["args"][0]["message_id"] for e in alice.get_received() if e["name"] == "message_sent"]
        data = dict(read=True, message_ids=[mid], sync_v2=True)
        with patch.dict(os.environ, TERMS_ENFORCEMENT_ENABLED="true"):
            bob.emit("receipts_v2", data)
            error, = bob.get_received()
            self.assertEqual(error["args"][0]["code"], "terms_required")
            with self.app.app_context():
                self.assertIsNone(PrivateMessage.query.one().seen_at)
                from app.models.policy_model import TermsAcceptance
                from app.models.user_model import User
                uid = User.query.filter_by(username="bob").one().id
                def remove_acceptance():
                    with self.app.app_context():
                        TermsAcceptance.query.filter_by(user_id=uid, version=policy_service.TERMS_VERSION).delete()
                        self.db.session.commit()
                self.addCleanup(remove_acceptance)
                self.assertTrue(policy_service.accept_terms("bob"))
            bob.emit("receipts_v2", data)
            self.assertIn("receipts_confirmed_v2", [e["name"] for e in bob.get_received()])
        stale, _ = self._replace_bob()
        stale.get_received()
        with patch.dict(os.environ, TERMS_ENFORCEMENT_ENABLED="true"):
            stale.emit("receipts_v2", data)
            error, = stale.get_received()
            self.assertEqual(error["args"][0]["code"], "account_unavailable")

    def test_receipt_pressure_leaves_rows_replayable_without_false_confirmation(self):
        from app.models.chat_message_model import PrivateMessage
        from app.services import durable_messaging
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        bob.get_received()
        alice.emit("send_message", dict(to="bob", message="cipher", encrypted_key="key",
                                        client_message_id="busy-op"))
        mid, = [e["args"][0]["message_id"] for e in alice.get_received() if e["name"] == "message_sent"]
        data = dict(read=True, message_ids=[mid], sync_v2=True)
        with patch("app.socket_events._receipt_slots") as slots, patch.object(durable_messaging, "receipts") as write:
            slots.acquire.return_value = False
            bob.emit("receipts_v2", data)
            write.assert_not_called()
            slots.release.assert_not_called()
            response, = bob.get_received()
            self.assertEqual(response["args"][0]["code"], "receipts_busy")
        with self.app.app_context():
            self.assertIsNone(PrivateMessage.query.one().seen_at)
        bob.emit("receipts_v2", data)
        self.assertIn("receipts_confirmed_v2", [e["name"] for e in bob.get_received()])
        with self.app.app_context():
            self.assertIsNotNone(PrivateMessage.query.one().seen_at)

    def test_cursor_receipts_are_scoped_and_do_not_rebroadcast_pending_pages(self):
        from app.models.chat_message_model import PrivateMessage
        from app.services import message_service
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        bob.get_received()
        alice.emit("send_message", dict(to="bob", message="cipher", encrypted_key="key",
                                        client_message_id="receipt-op"))
        mid, = [e["args"][0]["message_id"] for e in alice.get_received() if e["name"] == "message_sent"]
        with patch.dict(self.app.config, MESSAGING_SYNC_V2=True), patch.object(
            message_service, "peek_messages_batch"
        ) as pending:
            for read in (False, True, False):
                bob.emit("receipts_v2", dict(read=read, message_ids=[mid], sync_v2=True))
                reply, = [e["args"][0] for e in bob.get_received() if e["name"] == "receipts_confirmed_v2"]
                self.assertEqual(reply, dict(read=read, message_ids=[mid], username="bob"))
            pending.assert_not_called()
            bob.emit("sync_v2", {"cursor": "expired"})
            error, = [e["args"][0] for e in bob.get_received() if e["name"] == "sync_error_v2"]
            self.assertEqual(error, dict(code="invalid_cursor", previous="expired", username="bob"))
        with self.app.app_context():
            self.assertIsNotNone(PrivateMessage.query.one().seen_at)

    def test_group_rotation_revalidates_current_keys_without_persisting_comparison_map(self):
        from app.models.chat_message_model import GroupMessage, MessageDispatch
        from app.models.user_model import User
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        alice.get_received()
        with self.app.app_context():
            keys = {u.username: u.public_key for u in User.query.filter(User.username.in_(["alice", "bob"]))}
        body = dict(group_id=gid, message="cipher", client_message_id="rotate-group",
                    encrypted_keys={"alice": "a", "bob": "b"}, sender_public_key=keys["alice"],
                    member_public_keys=dict(keys, bob="retired"))
        alice.emit("send_group_message", body)
        error, = [e["args"][0] for e in alice.get_received() if e["name"] == "message_error"]
        self.assertEqual(error["code"], "group_keys_changed")
        with self.app.app_context():
            self.assertEqual(GroupMessage.query.count(), 0)
            self.assertEqual(MessageDispatch.query.count(), 0)
        body["member_public_keys"] = keys
        alice.emit("send_group_message", body)
        ack, = [e["args"][0] for e in alice.get_received() if e["name"] == "group_message_sent"]
        body["sender_public_key"] = "retired"
        alice.emit("send_group_message", body)
        replay, = [e["args"][0] for e in alice.get_received() if e["name"] == "group_message_sent"]
        self.assertEqual(ack["message_id"], replay["message_id"])
        with self.app.app_context():
            self.assertEqual(MessageDispatch.query.count(), 1)
            self.assertNotIn(keys["bob"], GroupMessage.query.one().encrypted_keys_json)

    def test_incomplete_group_keys_roll_back_and_allow_same_id_retry(self):
        from app.models.chat_message_model import GroupMessage, GroupMessageRecipient, MessageDispatch
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        data = dict(group_id=gid, message="cipher", client_message_id="refresh-keys",
                    encrypted_keys={"alice": "a"})
        alice.emit("send_group_message", data)
        error, = [e["args"][0] for e in alice.get_received() if e["name"] == "message_error"]
        self.assertEqual((error["code"], error["group_id"], error["client_message_id"]),
                         ("group_keys_changed", gid, "refresh-keys"))
        with self.app.app_context():
            self.assertEqual(GroupMessage.query.count(), 0)
            self.assertEqual(MessageDispatch.query.count(), 0)
        data["encrypted_keys"]["bob"] = "b"
        alice.emit("send_group_message", data)
        with self.app.app_context():
            self.assertEqual(GroupMessageRecipient.query.one().encrypted_key, "b")
            self.assertEqual(MessageDispatch.query.count(), 1)

    def test_invalid_attachment_is_correlated(self):
        alice = self._connect(self.alice_token)
        alice.emit("send_message", dict(to="bob", attachment="invalid", client_message_id="bad"))
        error, = [e["args"][0] for e in alice.get_received() if e["name"] == "message_error"]
        self.assertEqual((error["code"], error["to"], error["client_message_id"]),
                         ("invalid_attachment_payload", "bob", "bad"))

    def test_dispatch_retries_missing_group_key_and_recovers_from_scoped_record(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import GroupMessageRecipient, GroupMessageKeyRecipient, MessageDispatch
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        alice.emit("send_group_message", dict(group_id=gid, message="cipher",
                   encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="key-repair"))
        with self.app.app_context(), patch.object(delivery.socketio, "emit") as publish:
            GroupMessageRecipient.query.one().encrypted_key = None
            record = GroupMessageKeyRecipient.query.filter_by(recipient_username="bob").one()
            record.encrypted_key = ""
            self.db.session.commit()
            self.assertEqual(delivery.drain(), 1)
            publish.assert_not_called()
            job = MessageDispatch.query.one()
            self.assertIsNone(job.completed_at)
            self.assertEqual(job.error_class, "IncompleteAudience")
            record.encrypted_key = "restored"
            self.db.session.commit()
            self.assertTrue(delivery.retry_failed(job.id))
            self.assertEqual(delivery.drain(), 1)
            self.assertEqual(delivery.dispatch_health()["pending"], 0)
            sent, = [call for call in publish.call_args_list if call.args[0] == "new_group_message"]
            self.assertEqual(sent.kwargs["room"], self._room("bob"))
            self.assertEqual(sent.args[1]["encrypted_keys"], {"bob": "restored"})

    def test_group_revalidates_membership_and_keeps_one_recipient(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import GroupMessageRecipient
        from app.models.group_model import GroupMember
        from app.models.user_model import User
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        bob = self._connect(self.bob_token)
        for _ in range(2):
            alice.emit("send_group_message", dict(group_id=gid, message="cipher",
                       encrypted_keys={"alice":"a", "bob":"b"}, client_message_id="group-op"))
        with self.app.app_context():
            self.assertEqual(GroupMessageRecipient.query.one().encrypted_key, "b")
            user = User.query.filter_by(username="bob").one()
            GroupMember.query.filter_by(user_id=user.id, group_id=gid).delete()
            self.db.session.commit()
            self.assertEqual(delivery.drain(), 1)
        self.assertFalse(any(e["name"] == "new_group_message" for e in bob.get_received()))

    def test_legacy_upgrade_requires_verified_refresh_postdating_account(self):
        from flask_jwt_extended import create_refresh_token, decode_token
        from app.models.user_model import User
        with self.app.app_context():
            user = User.query.filter_by(username="bob").one()
            original = user.created_at
            try:
                user.created_at = datetime.utcnow() - timedelta(days=1)
                self.db.session.commit()
                legacy = create_refresh_token(identity="bob")
                def refresh(token):
                    response = self.app.test_client().post("/api/auth/refresh", headers={
                        "Authorization": "Bearer " + token})
                    self.assertEqual(response.status_code, 200)
                    return decode_token(response.json["access_token"])
                self.assertEqual(refresh(legacy)["messaging_upgrade_from"], decode_token(legacy)["jti"])
                claimed = self.auth_service.login("bob", "pass123")["refresh_token"]
                self.assertNotIn("messaging_upgrade_from", refresh(claimed))
                user.created_at = datetime.utcnow() + timedelta(seconds=1)
                self.db.session.commit()
                response = self.app.test_client().post("/api/auth/refresh", headers={
                    "Authorization": "Bearer " + legacy})
                self.assertEqual(response.status_code, 401)
            finally:
                user.created_at = original
                self.db.session.commit()

    def test_account_partition_survives_refresh_but_retired_tokens_cannot_reconnect(self):
        from flask_jwt_extended import decode_token
        from app.models.user_model import User
        from app.services import policy_service
        with self.app.app_context():
            tokens = self.auth_service.login("bob", "pass123")
            old = decode_token(tokens["access_token"])["messaging_account"]
            renewed = self.auth_service.refresh_access_token("bob")
            self.assertEqual(old, decode_token(renewed["access_token"])["messaging_account"])
            self.assertEqual(old, decode_token(tokens["refresh_token"])["messaging_account"])
            user = User.query.filter_by(username="bob").one()
            original = user.created_at
            user.created_at = original + timedelta(microseconds=1)
            self.db.session.commit()
            try:
                self.assertNotEqual(old, policy_service.messaging_account(user))
                for token in tokens.values():
                    self.assertTrue(policy_service.token_revoked(decode_token(token)))
                client = self.socketio.test_client(self.app, auth={"token": tokens["access_token"]})
                self.assertFalse(client.is_connected())
                response = self.app.test_client().post("/api/auth/refresh", headers={
                    "Authorization": "Bearer " + tokens["refresh_token"]})
                self.assertEqual(response.status_code, 401)
            finally:
                user.created_at = original
                self.db.session.commit()
        self.assertFalse(self.socketio.test_client(self.app, auth={"token": tokens["refresh_token"]}).is_connected())

    def test_reused_name_cannot_receive_or_acknowledge_previous_account_history(self):
        from app.services import durable_messaging as delivery
        from app.models.user_model import User
        with self.app.app_context():
            data, _ = self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="op")
            bob = User.query.filter_by(username="bob").one()
            original = bob.created_at
            bob.created_at = datetime.utcnow() + timedelta(seconds=1)
            self.db.session.commit()
            self.assertEqual(delivery.repo.peek_messages_batch("bob"), [])
            self.assertEqual(delivery.repo.get_private_unread_summary("bob"), {})
            self.assertEqual(delivery.repo.get_private_message_history("bob", "alice")["messages"], [])
            self.assertEqual(delivery.receipts("bob", [data["message_id"]], True), [])
            with patch.object(delivery.socketio, "emit") as publish:
                self.assertEqual(delivery.drain(), 1)
                publish.assert_not_called()
            bob.created_at = original
            self.db.session.commit()
            self.assertEqual(len(delivery.repo.peek_messages_batch("bob")), 1)

    def test_canonical_web_push_excludes_predecessor_subscriptions_and_retired_jobs(self):
        import time
        from app.services import web_push_service
        from app.routes.web_session import WebSession, WebPushSubscription, SESSION_SECONDS
        from app.models.user_model import User
        with self.app.app_context(), patch.object(web_push_service, "_sender_config", return_value=("fixture", "fixture")), \
                patch.object(web_push_service, "_send") as send:
            user = User.query.filter_by(username="bob").one()
            original = user.created_at
            try:
                user.created_at = datetime.utcnow() - timedelta(seconds=10)
                for name, age in [("stale", 20), ("current", 2)]:
                    self.db.session.add(WebSession(digest=name, username="bob",
                        expires_at=int(time.time()) + SESSION_SECONDS - age))
                    self.db.session.add(WebPushSubscription(session_digest=name, endpoint_digest=name,
                        endpoint="fixture", p256dh="fixture", auth="fixture"))
                self.db.session.commit()
                row, _ = self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="op")
                notification = dict(kind="private", account="bob", sender="alice", eventId=row["message_id"])
                task = dict(notification=notification, expires_at=int(time.time()) + 60, canonical=True)
                web_push_service.process_notification_task(task)
                send.assert_called_once()
                self.assertEqual(send.call_args.args[0].session_digest, "current")
                self.assertEqual(send.call_args.args[1], notification)
                user.created_at = datetime.utcnow() + timedelta(seconds=1)
                self.db.session.commit()
                web_push_service.process_notification_task(task)
                send.assert_called_once()
            finally:
                user.created_at = original
                WebPushSubscription.query.filter(WebPushSubscription.session_digest.in_(["current", "stale"])).delete()
                WebSession.query.filter(WebSession.digest.in_(["current", "stale"])).delete()
                self.db.session.commit()

    def test_private_provider_work_rechecks_sender_after_staging(self):
        from app.services import durable_messaging as delivery, message_push, web_push_service, apns_service
        from app.models.user_model import User
        with self.app.app_context(), patch.dict(self.app.config, MESSAGING_DURABLE_PUSH=True), \
                patch.object(apns_service, "_configuration", return_value=None), \
                patch.object(web_push_service, "_sender_config", return_value=True), \
                patch.object(web_push_service, "process_notification_task") as provider:
            data, _ = self.message_service.send_message_with_status(
                "alice", "bob", "body", "key", client_message_id="op")
            self.assertEqual(delivery.drain(), 1)
            sender = User.query.filter_by(username="alice").one()
            original = sender.created_at
            try:
                sender.created_at = datetime.utcnow() + timedelta(seconds=1)
                self.db.session.commit()
                self.assertTrue(message_push.process(*message_push.claim()))
                provider.assert_not_called()
                with patch.object(message_push, "stage") as stage:
                    delivery._private(data["message_id"])
                    stage.assert_not_called()
            finally:
                sender.created_at = original
                self.db.session.commit()

    def test_push_rechecks_deletion_and_revocation_after_staging(self):
        from app.services import durable_messaging as delivery, message_push, apns_service, web_push_service
        from app.models.chat_message_model import PrivateMessage
        from app.models.group_model import GroupMember
        from app.models.user_model import User
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        alice.emit("send_group_message", dict(group_id=gid, message="cipher",
                   encrypted_keys={"alice": "a", "bob": "b"}, client_message_id="group-op"))
        with self.app.app_context(), patch.dict(self.app.config, MESSAGING_DURABLE_PUSH=True), \
                patch.object(apns_service, "_configuration", return_value=None), \
                patch.object(web_push_service, "_sender_config", return_value=True), \
                patch.object(web_push_service, "process_notification_task") as provider:
            self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="op")
            self.assertEqual(delivery.drain(), 2)
            self.assertEqual(message_push.health()["pending"], 2)
            PrivateMessage.query.one().deleted_for_everyone = True
            user = User.query.filter_by(username="bob").one()
            GroupMember.query.filter_by(user_id=user.id, group_id=gid).delete()
            self.db.session.commit()
            for _ in range(2):
                self.assertTrue(message_push.process(*message_push.claim()))
            provider.assert_not_called()
            self.assertEqual(message_push.health()["pending"], 0)

    def test_provider_recovery_is_independent_of_message_delivery(self):
        from app.services import durable_messaging as delivery, message_push, apns_service, web_push_service
        from app.models.chat_message_model import MessagePush
        with self.app.app_context(), patch.dict(self.app.config, MESSAGING_DURABLE_PUSH=True), \
                patch.object(apns_service, "_configuration", return_value=True), \
                patch.object(web_push_service, "_sender_config", return_value=None), \
                patch.object(apns_service, "process_notification_task") as provider, \
                patch.object(delivery.push_notification_service, "enqueue_notification") as legacy:
            data, _ = self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="op")
            self.assertEqual(delivery.drain(), 1)
            delivery._private(data["message_id"])
            self.assertEqual(MessagePush.query.count(), 1)
            self.assertEqual(delivery.dispatch_health()["pending"], 0)
            legacy.assert_not_called()
            old = message_push.claim()
            self.assertIsNone(message_push.claim())
            MessagePush.query.one().available_at = datetime.utcnow() - timedelta(seconds=1)
            self.db.session.commit()
            current = message_push.claim()
            self.assertFalse(message_push.process(*old))
            provider.assert_not_called()
            provider.side_effect = TimeoutError
            self.assertFalse(message_push.process(*current))
            self.assertEqual(MessagePush.query.one().error_class, "TimeoutError")
            MessagePush.query.one().available_at = datetime.utcnow() - timedelta(seconds=1)
            self.db.session.commit()
            provider.side_effect = None
            self.assertTrue(message_push.process(*message_push.claim()))
            self.assertEqual(provider.call_count, 2)
            self.assertEqual(provider.call_args.args[0]["notification"],
                             dict(account="bob", kind="private", sender="alice", eventId=data["message_id"]))
            self.assertIsNone(message_push.claim())

    def test_contact_broker_failure_keeps_job_and_recomputes_unread_on_retry(self):
        from app.services import durable_messaging as delivery
        from app.services.dispatch_broker import BrokerPublishFailed
        with self.app.app_context():
            data, _ = self.message_service.send_message_with_status(
                "alice", "bob", "body", "key", client_message_id="op")
            job, = delivery.claim()
            updates = []
            def publish(event, body, **kwargs):
                if event == "contacts_updated" and body["contact"] == "alice":
                    updates.append(body["unread_count"])
                    if len(updates) == 1:
                        raise BrokerPublishFailed()
            with patch.object(delivery.socketio, "emit", side_effect=publish):
                self.assertFalse(delivery.process(*job))
                self.assertEqual(delivery.dispatch_health()["broker_failures"], 1)
                delivery.receipts("bob", [data["message_id"]], True)
                self.assertTrue(delivery.retry_failed(job[0]))
                retry, = delivery.claim()
                self.assertTrue(delivery.process(*retry))
                self.assertEqual(updates, [1, 0])
                self.assertEqual(delivery.dispatch_health()["pending"], 0)

    def test_push_enqueue_failure_is_visible_and_replay_is_fenced(self):
        from app.services import durable_messaging as delivery
        with self.app.app_context():
            self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="op")
            job, = delivery.claim()
            self.assertFalse(delivery.retry_failed(job[0]))
            with patch.object(delivery.push_notification_service, "enqueue_notification", return_value=False):
                self.assertFalse(delivery.process(*job))
            self.assertEqual(delivery.dispatch_health()["push_failures"], 1)
            self.assertTrue(delivery.retry_failed(job[0]))
            current, = delivery.claim()
            self.assertFalse(delivery.retry_failed(job[0]))
            self.assertTrue(delivery.process(*current))
            self.assertFalse(delivery.retry_failed(job[0]))
            self.assertEqual(delivery.dispatch_health()["pending"], 0)

    def test_tied_history_and_retry_after_cache_failure(self):
        from app.services import durable_messaging as delivery, history_cursor
        from app.models.chat_message_model import PrivateMessage, MessageDispatch
        with self.app.app_context():
            for n in range(3):
                self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id=str(n))
            PrivateMessage.query.update(dict(timestamp=datetime.utcnow()))
            self.db.session.commit()
            first = delivery.repo.get_private_message_history("bob", "alice", 2)
            cursor = history_cursor.encode("private", "bob", "alice", first["next_before"], first["next_id"])
            with self.assertRaises(ValueError):
                history_cursor.decode("private", "carol", "alice", cursor)
            second = delivery.repo.get_private_message_history("bob", "alice", 2,
                     history_cursor.decode("private", "bob", "alice", cursor))
            self.assertEqual(len({m["message_id"] for m in first["messages"] + second["messages"]}), 3)
            with patch.object(delivery.repo, "record_conversation_timestamp", side_effect=ConnectionError):
                self.assertEqual(delivery.drain(), 3)
            self.assertEqual(MessageDispatch.query.filter_by(error_class="ConnectionError").count(), 3)
            self.assertEqual(delivery.claim(), [])

    def test_group_list_batches_unread_and_excludes_hides_expiry_and_rejoins(self):
        from app.services import durable_messaging as delivery, group_service
        from app.models.chat_message_model import GroupMessage, GroupMessageUserDelete
        from app.models.group_model import GroupMember
        from app.models.user_model import User
        from sqlalchemy import event
        groups = [self._create_group(f"batch-{i}") for i in range(5)]
        with self.app.app_context():
            ids = []
            for gid in groups:
                payload = delivery.repo.build_group_message_payload("alice", gid, "cipher",
                    encrypted_keys={"alice": "a", "bob": "b"}, client_message_id=f"group-{gid}")
                delivery.accept(payload)
                ids.append(payload["message_id"])
            delivery.receipts("bob", ids, False)
            delivery.receipts("bob", [ids[1]], True)
            self.db.session.add(GroupMessageUserDelete(message_id=ids[2], group_id=groups[2], username="bob"))
            GroupMessage.query.filter_by(message_id=ids[3]).update(dict(expires_at=datetime.utcnow() - timedelta(seconds=1)))
            bob = User.query.filter_by(username="bob").one()
            GroupMember.query.filter_by(group_id=groups[4], user_id=bob.id).update(
                dict(joined_at=datetime.utcnow() + timedelta(seconds=1)))
            self.db.session.commit()
            batches = []
            def capture(conn, cursor, statement, params, context, many):
                if "group_message_recipients" in statement and "GROUP BY" in statement:
                    batches.append(1)
            event.listen(self.db.engine, "before_cursor_execute", capture)
            try:
                result = group_service.get_user_groups("bob")
            finally:
                event.remove(self.db.engine, "before_cursor_execute", capture)
            self.assertEqual(len(batches), 1)
            self.assertEqual({g["id"]: g["unread_count"] for g in result},
                             {gid: int(gid == groups[0]) for gid in groups})

    def test_receipt_batch_scoped_and_replayed(self):
        from app.services import durable_messaging as delivery
        from app.models.chat_message_model import GroupMessageRecipient, PrivateMessage
        gid = self._create_group()
        alice = self._connect(self.alice_token)
        alice.emit("send_group_message", dict(group_id=gid, message="cipher",
                   encrypted_keys={"alice":"a", "bob":"b"}, client_message_id="group-op"))
        with self.app.app_context():
            self.message_service.send_message_with_status("alice", "bob", "body", "key", client_message_id="p")
            ids = [PrivateMessage.query.one().message_id, GroupMessageRecipient.query.one().message_id]
            self.assertEqual(delivery.receipts("carol", ids, True), [])
            self.assertEqual(len(delivery.receipts("bob", ids, False)), 2)
            self.assertEqual(delivery.repo.get_group_unread_count("bob", gid), 1)
            self.assertEqual(len(delivery.receipts("bob", ids, True)), 2)
            self.assertEqual(delivery.receipts("bob", ids, False), [])
            self.assertEqual(delivery.repo.get_group_unread_count("bob", gid), 0)

    def test_backfill_rejects_misrouted_or_malformed_rows_before_insert(self):
        import json
        import migrate_chat_message_persistence as migration
        from app.models.chat_message_model import PrivateMessage
        with self.app.app_context(), patch.object(migration, "redis_client", self.fake_redis):
            key = migration.repo._inbox_index_payload_key("bob")
            payload = migration.repo.build_message_payload("alice", "cipher", "key", client_message_id="op")
            mid = payload["message_id"]
            for change in ({"message_id": "wrong"}, {"to": "eve"}, {"timestamp": "invalid"}):
                self.fake_redis.hset(key, mid, json.dumps(dict(payload, **change)))
                with self.assertRaises(ValueError):
                    migration.backfill()
                self.assertEqual(PrivateMessage.query.count(), 0)
            self.fake_redis.hset(key, mid, json.dumps(payload))
            self.assertEqual(migration.backfill()["private"], 1)
            self.assertEqual(migration.backfill(verify_only=True)["checked"], 1)

            for change in ({"message": "other"}, {"encrypted_key": "other"}, {"attachment": {"id": 2}},
                           {"client_message_id": "different"}, {"encrypted_reply_key": "other"}):
                self.fake_redis.hset(key, mid, json.dumps(dict(payload, **change)))
                for verify in (True, False):
                    with self.assertRaisesRegex(ValueError, "content conflicts"):
                        migration.backfill(verify_only=verify)
                self.assertEqual(PrivateMessage.query.one().encrypted_key, "key")

    def test_backfill_rejects_ambiguous_keys_and_cross_scope_ids(self):
        import json
        import migrate_chat_message_persistence as migration
        from app.models.chat_message_model import GroupMessage, GroupMessageRecipient
        from app.services import durable_messaging as delivery
        gid = self._create_group()
        with self.app.app_context(), patch.object(migration, "redis_client", self.fake_redis):
            payload = delivery.repo.build_group_message_payload("alice", gid, "original",
                      encrypted_keys={"bob": "wrapped"}, client_message_id="op")
            mid = payload["message_id"]
            key = delivery.repo._group_inbox_index_payload_key("bob", gid)
            delivery.repo.store_group_key_records(gid, "alice", "ref", {"bob": "other"})
            for changes in (dict(group_key_ref="ref"),
                            dict(recipient_key_records=[dict(recipient="bob", encrypted_key="other"),
                                                        dict(recipient="bob", encrypted_key="wrapped")]),
                            dict(encryption_mode="none")):
                self.fake_redis.hset(key, mid, json.dumps(dict(payload, **changes)))
                with self.assertRaises(ValueError):
                    migration.backfill()
                self.assertEqual(GroupMessage.query.count(), 0)
                self.assertEqual(GroupMessageRecipient.query.count(), 0)
            private = delivery.repo.build_message_payload("alice", "cipher", "key")
            delivery.repo._upsert_private_message(dict(private, message_id=mid), "bob")
            self.fake_redis.hset(key, mid, json.dumps(payload))
            with self.assertRaisesRegex(ValueError, "overlaps"):
                migration.backfill()
            self.assertEqual(GroupMessage.query.count(), 0)

    def test_legacy_backfill_preserves_canonical_and_keys(self):
        import json
        import migrate_chat_message_persistence as migration
        from app.models.chat_message_model import GroupMessageRecipient, GroupMessage
        from app.services import durable_messaging as delivery
        gid = self._create_group()
        with self.app.app_context(), patch.object(migration, "redis_client", self.fake_redis):
            payload = delivery.repo.build_group_message_payload("alice", gid, "original",
                      encrypted_keys={"bob":"wrapped"}, client_message_id="op")
            key = delivery.repo._group_inbox_index_payload_key("bob", gid)
            self.fake_redis.hset(key, payload["message_id"], json.dumps(payload))
            self.assertEqual(migration.backfill()["recipients"], 1)
            for change in ({"message": "stale"}, {"encrypted_key": "wrong"},
                           {"encrypted_keys": {"bob": "wrong"}, "recipient_key_records": []}):
                self.fake_redis.hset(key, payload["message_id"], json.dumps(dict(payload, **change)))
                for verify in (False, True):
                    with self.assertRaises(ValueError):
                        migration.backfill(verify_only=verify)
            self.fake_redis.hset(key, payload["message_id"], json.dumps(payload))
            self.assertEqual(migration.backfill()["group"], 0)
            self.assertEqual(migration.backfill(verify_only=True)["checked"], 1)
            self.assertEqual(GroupMessage.query.one().encrypted_message, "original")
            self.assertEqual(GroupMessageRecipient.query.one().encrypted_key, "wrapped")
