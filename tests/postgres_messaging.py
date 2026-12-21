"""Integration suite with a new private PostgreSQL cluster on every run."""
from contextlib import closing, contextmanager
from unittest.mock import patch
import time
import redis
import os
import json
from pathlib import Path
import tempfile
import subprocess
import sys
from datetime import datetime, timedelta
import unittest
from concurrent.futures import ThreadPoolExecutor

import pgserver
import psycopg2


@contextmanager
def isolated_redis(path, client):
    process = subprocess.Popen(["redis-server", "--port", "0", "--unixsocket", path,
                                "--unixsocketperm", "700", "--dir", str(Path(path).parent),
                                "--save", "", "--appendonly", "no"], stdout=subprocess.DEVNULL)
    try:
        for _ in range(100):
            if process.poll() is not None:
                raise RuntimeError("Disposable Redis exited")
            if Path(path).exists() and client.ping():
                break
            time.sleep(.025)
        else:
            raise TimeoutError("Disposable Redis startup timed out")
        yield
    finally:
        client.connection_pool.disconnect()
        process.terminate()
        process.wait(timeout=5)


class PostgresDelivery(unittest.TestCase):
    def test_change_index(self):
        with tempfile.TemporaryDirectory() as root:
            server = pgserver.get_server(root)
            try:
                self.exercise(server.get_uri())
            finally:
                server.cleanup()

    def check_contacts(self, conn, url, app):
        from app.db import db
        from app.repositories import message_repository as repo
        from app.services import contact_service
        from migrate_messaging_unread import install, verify

        with conn, conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users(username,password_hash,public_key,created_at,is_suspended)
                SELECT 'peer'||lpad(n::text,4,'0'),'disabled','fixture','2025-01-01',false
                FROM generate_series(0,1060) n;
                INSERT INTO follows(follower_id,following_id,created_at)
                SELECT u.id,v.id,now() FROM users u,users v
                WHERE u.username='peer0000' AND v.username>='peer1000';
                INSERT INTO private_messages(message_id,sender_username,recipient_username,
                                             message_type,timestamp,deleted_for_everyone)
                SELECT username,CASE WHEN username='peer1000' THEN 'peer0000' ELSE username END,
                       CASE WHEN username='peer1000' THEN username ELSE 'peer0000' END,
                       'text','2026-01-01',false
                FROM users WHERE username BETWEEN 'peer0001' AND 'peer1000' ORDER BY users.username;
                ANALYZE users; ANALYZE follows; ANALYZE messaging_contact_heads;
            """)
            cur.execute("SELECT id FROM users WHERE username='peer0000'")
            uid = cur.fetchone()[0]
            cur.execute("EXPLAIN (ANALYZE,FORMAT JSON) " + repo.CONTACT_PAGE_SQL
                        .replace(':uid', str(uid)).replace(':size', '20').replace(':skip', '0'))
            plan = cur.fetchone()[0][0]["Plan"]
            def nodes(node):
                yield node
                for child in node.get("Plans", []):
                    yield from nodes(child)
            self.assertTrue(any(n.get("Index Name") == "ix_messaging_contact_page"
                                and n["Actual Rows"] == 20 for n in nodes(plan)))
            self.assertFalse(any(n.get("Relation Name") == "private_messages" for n in nodes(plan)))
            self.assertTrue(all(n["Plans"][0]["Actual Rows"] <= 20 for n in nodes(plan)
                                if n["Node Type"] == "Sort" and n["Actual Loops"]))
        app.config["MESSAGING_UNREAD_PROJECTION"] = True
        owner = "peer0000"
        expected = [f"peer{i:04d}" for i in [*range(1000, 0, -1), *range(1001, 1061)]]
        for offset in range(0, 1200, 73):
            self.assertEqual(repo.projected_contacts(owner, offset, 73), (1060, expected[offset:offset+73]))
        with patch.object(contact_service, "get_users_online_status", return_value={}), \
                patch.object(repo, "get_contact_timestamp_scores", side_effect=AssertionError):
            first = contact_service.get_contacts_with_message_status(owner)
            self.assertEqual(first["total"], 1060)
            self.assertFalse(first["contacts"][0]["has_message"])
            self.assertEqual(first["contacts"][0]["last_message"]["from"], owner)
            self.assertEqual(first["contacts"][1]["last_message"]["from"], "peer0999")
            follow, = contact_service.get_contacts_delta(owner, ["peer1001"])["contacts"]
            self.assertIsNone(follow["last_message"])
            self.assertTrue(first["contacts"][1]["has_message"])
        db.session.commit()
        verify(conn)
        def write(sql):
            with conn, conn.cursor() as cur:
                cur.execute(sql)

        write("""INSERT INTO private_message_user_deletes(message_id,username,deleted_at)
                 VALUES ('peer0999','peer0000',now())""")
        self.assertEqual(repo.projected_contacts(owner, 0, 2), (1059, ["peer1000", "peer0998"]))
        self.assertEqual(repo.projected_contacts("peer0999", 0, 1), (1, [owner]))
        self.assertFalse(repo.projected_unread(owner, "peer0999"))
        self.assertFalse(repo.projected_contact_details(owner, ["peer0999"]))
        write("DELETE FROM private_message_user_deletes WHERE message_id='peer0999'")
        write("UPDATE private_messages SET deleted_for_everyone=true WHERE message_id='peer0999'")
        self.assertEqual(repo.projected_contacts("peer0999", 0, 1), (0, []))
        write("UPDATE private_messages SET deleted_for_everyone=false WHERE message_id='peer0999'")
        self.assertEqual(repo.projected_contacts(owner, 0, 2), (1060, expected[:2]))
        db.session.commit()

        def contender(i):
            with closing(psycopg2.connect(url)) as other, other, other.cursor() as cur:
                cur.execute("SET LOCAL statement_timeout='5s'")
                cur.execute("""INSERT INTO private_messages(message_id,sender_username,recipient_username,
                                message_type,timestamp,deleted_for_everyone)
                             VALUES (%s,%s,%s,'text',timestamp '2026-02-01'+%s*interval '1 second',false)""",
                            (f"race-{i}", *([owner, "peer0001"] if i%2 else ["peer0001", owner]), i))
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(contender, reversed(range(16))))
        self.assertEqual(repo.projected_contacts(owner, 0, 1), (1060, ["peer0001"]))
        self.assertEqual(repo.projected_unread(owner, "peer0001")["peer0001"]["count"], 9)
        with patch.object(contact_service, "get_users_online_status", return_value={}):
            item, = contact_service.get_contacts_delta(owner, ["peer0001"])["contacts"]
            self.assertTrue(item["has_message"])
            self.assertEqual(item["last_message"]["from"], owner)
        db.session.commit()
        verify(conn)
        write("DELETE FROM private_messages WHERE message_id LIKE 'race-%'")
        self.assertEqual(repo.projected_contacts(owner, 0, 2), (1060, expected[:2]))
        db.session.commit()
        from app.services.policy_service import recipient_binding
        def peer_snapshot():
            viewer = repo.User.query.filter_by(username=owner).populate_existing().one()
            peer = repo.User.query.filter_by(username="peer0999").populate_existing().one()
            return recipient_binding(peer), repo.private_cache_floor(viewer, peer)
        original_binding, old_floor = peer_snapshot()
        db.session.commit()
        write("DELETE FROM users WHERE username='peer0999'")
        self.assertEqual(repo.projected_contacts(owner, 0, 2), (1059, ["peer1000", "peer0998"]))
        write("""INSERT INTO users(username,password_hash,public_key,created_at,is_suspended)
                 VALUES ('peer0999','disabled','fixture','2026-03-01',false);
                 INSERT INTO follows(follower_id,following_id,created_at)
                 SELECT u.id,v.id,now() FROM users u,users v
                 WHERE u.username='peer0000' AND v.username='peer0999'""")
        replacement_binding, empty_floor = peer_snapshot()
        self.assertNotEqual(original_binding, replacement_binding)
        self.assertGreater(empty_floor, old_floor)
        self.assertEqual(repo.projected_contacts(owner, 999, 1), (1060, ["peer0999"]))
        self.assertEqual(repo.projected_contacts("peer0999", 0, 1), (0, []))
        for flag in (False, True):
            app.config["MESSAGING_UNREAD_PROJECTION"] = flag
            self.assertFalse(repo.get_private_unread_summary(owner, "peer0999"))
            self.assertFalse(repo.get_private_message_history(owner, "peer0999")["messages"])
            with patch.object(contact_service, "get_users_online_status", return_value={}):
                delta = contact_service.get_contacts_delta(owner, ["peer0999"])
                self.assertFalse(delta["contacts"][0]["has_message"])
                self.assertIsNone(delta["contacts"][0]["last_message"])
        write("""INSERT INTO private_messages(message_id,sender_username,recipient_username,
                            message_type,timestamp,deleted_for_everyone)
                 VALUES ('replacement','peer0999','peer0000','text','2026-04-01',false)""")
        self.assertEqual(peer_snapshot(), (replacement_binding, "2026-04-01T00:00:00.000000Z"))
        self.assertEqual(repo.projected_unread(owner, "peer0999")["peer0999"]["count"], 1)
        db.session.commit()
        verify(conn)
        install(conn)
        install(conn)
        self.assertEqual(repo.projected_contacts(owner, 0, 1), (1060, ["peer0999"]))
        db.session.commit()
        app.config["MESSAGING_UNREAD_PROJECTION"] = False

    def exercise(self, url):
        os.environ.update(DATABASE_URL=url, JWT_SECRET_KEY="fixture" * 8, DURABLE_MESSAGING="1",
                          REDIS_PORT="1", MESSAGING_SYNC_V2="1", SOCKETIO_ASYNC_MODE="threading",
                          PYTHON_DOTENV_DISABLED="1", SOCKETIO_MESSAGE_QUEUE="")
        from flask import Flask
        from app.config import Config
        from app.db import db
        from app.models.user_model import User
        from app.models.group_model import Group, GroupMember
        from app.models.chat_message_model import PrivateMessage, MessageDispatch, MessageReaction
        from app.services import durable_messaging as delivery, message_sync
        from migrate_messaging_sync import install, install_dispatch

        app = Flask(__name__)
        app.config.from_object(Config)
        db.init_app(app)
        with app.app_context(), closing(psycopg2.connect(url)) as conn:
            # Exercise the additive migration independently of create_all at startup.
            db.metadata.create_all(db.engine, tables=[
                table for table in db.metadata.sorted_tables if table.name not in {"message_dispatch", "message_push"}
            ])
            install_dispatch(conn)
            users = [User(username=name,password_hash="disabled",public_key="key",created_at=datetime(2025, 1, 1))
                     for name in ("alice","bob","eve")]
            db.session.add_all(users)
            db.session.flush()
            db.session.add(Group(id=1, name="chat", creator_id=users[0].id))
            db.session.flush()
            db.session.add_all(GroupMember(group_id=1,user_id=user.id) for user in users[:2])
            db.session.commit()

            from app.services.media_submission_replay import lock_attachment_owner
            from app.services.policy_service import messaging_account
            from flask import g
            with app.test_request_context("/"):
                g.messaging_account = messaging_account(users[1])
                self.assertFalse(lock_attachment_owner("alice", 1))
                db.session.rollback()
                self.assertTrue(lock_attachment_owner("bob", 1))
                for statement in (
                    "UPDATE users SET is_suspended=true WHERE username='bob'",
                    "DELETE FROM group_members WHERE group_id=1 AND user_id=(SELECT id FROM users WHERE username='bob')",
                ):
                    with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                        cur.execute("SET LOCAL lock_timeout='150ms'")
                        cur.execute(statement)
                db.session.rollback()

            # A locked job is skipped, unexpired, pending and recently completed rows survive.
            from app.models.chat_message_model import MessagePush
            from app.services.message_push import prune_completed
            now = datetime.utcnow()
            old = now - timedelta(days=8)
            for i, (completed, expiry) in enumerate([
                (old, old), (old, old), (old, old), (None, old),
                (now, old), (old, now + timedelta(minutes=5)),
            ]):
                db.session.add(MessagePush(message_id=str(i), recipient_id=users[0].id,
                    provider="web", completed_at=completed, expires_at=expiry, available_at=now))
            db.session.commit()
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM message_push WHERE message_id='0' FOR UPDATE")
                self.assertEqual(prune_completed(7, limit=1), 1)
                self.assertEqual(prune_completed(7), 1)
                self.assertEqual(prune_completed(7), 0)
            conn.rollback()
            self.assertEqual(prune_completed(7), 1)
            self.assertEqual({j.message_id for j in MessagePush.query.all()}, {"3", "4", "5"})
            MessagePush.query.delete()
            db.session.commit()

            # A request can have cached the previous user during JWT validation.
            from app.services import auth_service, policy_service
            from app.models.policy_model import DeletedAccount
            old_user = User.query.filter_by(username="eve").one()
            claims = dict(sub="eve", type="refresh", iat=1800000000,
                          messaging_account=policy_service.messaging_account(old_user))
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE users SET created_at='2025-01-02' WHERE username='eve'")
            with self.assertRaises(auth_service.AuthError):
                auth_service.refresh_access_token("eve", verified_refresh=claims)
            db.session.rollback()
            claims.pop("messaging_account")
            db.session.add(DeletedAccount(account_digest=policy_service.account_digest("eve"),
                                          revoked_through=claims["iat"]))
            db.session.commit()
            with self.assertRaises(auth_service.AuthError):
                auth_service.refresh_access_token("eve", verified_refresh=claims)
            db.session.rollback()
            claims["iat"] += 1
            def during_signing(**kwargs):
                with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                    cur.execute("SET LOCAL lock_timeout='150ms'")
                    cur.execute("DELETE FROM users WHERE username='eve'")
                return "fixture"
            with patch.object(auth_service, "create_access_token", side_effect=during_signing) as sign:
                auth_service.refresh_access_token("eve", verified_refresh=claims)
                sign.assert_called_once()
            db.session.rollback()

            binding = delivery.policy_service.recipient_binding(User.query.filter_by(username="bob").one())
            def send(n):
                with app.app_context():
                    payload = delivery.repo.build_message_payload("alice","cipher","b",client_message_id=str(n))
                    return delivery.accept(payload,recipient="bob", recipient_binding=binding, recipient_key="key")[0]["message_id"]

            original_private = delivery.stage_private
            def check_private_locks(*args, **kwargs):
                for statement in (
                    "UPDATE users SET is_suspended=true WHERE username='alice'",
                    "UPDATE users SET public_key='rotated' WHERE username='bob'",
                    "DELETE FROM users WHERE username='bob'",
                    "INSERT INTO blocks(blocker_id, blocked_id, created_at) VALUES (2,1,now())",
                ):
                    with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                        cur.execute("SET LOCAL lock_timeout='150ms'")
                        cur.execute(statement)
                original_private(*args, **kwargs)

            with patch.object(delivery, "stage_private", side_effect=check_private_locks):
                mid = send(1)
            def check_private_publication(event, payload, room):
                if event == "new_message":
                    with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                        cur.execute("SET LOCAL lock_timeout='150ms'")
                        cur.execute("UPDATE private_messages SET deleted_for_everyone=true WHERE message_id=%s", (mid,))
            with patch.object(delivery.repo, "record_conversation_timestamp"), patch.object(delivery, "_push"), \
                    patch.object(delivery.socketio, "emit", side_effect=check_private_publication) as emitted:
                delivery._private(mid)
                self.assertIn("new_message", [call.args[0] for call in emitted.call_args_list])
            install(conn)
            install(conn)
            with ThreadPoolExecutor(5) as pool:
                self.assertEqual(len(set(pool.map(send, [2]*10))), 1)
            self.assertEqual(PrivateMessage.query.count(), 2)
            self.assertEqual(MessageDispatch.query.count(), 2)
            from run_messaging_scheduler import acquire_leadership
            with db.engine.connect() as leader, db.engine.connect() as standby:
                try:
                    self.assertTrue(acquire_leadership(leader))
                    self.assertFalse(acquire_leadership(standby))
                    leader_pid = leader.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
                    leader.invalidate()
                    # Client close precedes server-side session teardown. Observe
                    # the actual loss of the leader before asserting takeover.
                    deadline = time.monotonic() + 2
                    while True:
                        with conn, conn.cursor() as cur:
                            cur.execute("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=%s)", (leader_pid,))
                            if not cur.fetchone()[0]:
                                break
                        self.assertLess(time.monotonic(), deadline, "Scheduler session stayed open")
                        time.sleep(.01)
                    self.assertTrue(acquire_leadership(standby))
                finally:
                    leader.invalidate()
                    standby.invalidate()

            # An isolated publisher exits abruptly after claim commit, before any I/O.
            # Pass the disposable connection through inherited environment only.
            crashed = subprocess.run([sys.executable, "-c", """
import os, json
from flask import Flask
from app.config import Config
from app.db import db
from app.services.durable_messaging import claim
app = Flask(__name__)
app.config.from_object(Config)
db.init_app(app)
with app.app_context():
    print(json.dumps(claim(limit=1)), flush=True)
    os._exit(17)
"""], capture_output=True, timeout=30, text=True)
            self.assertEqual(crashed.returncode, 17)
            abandoned, = json.loads(crashed.stdout.splitlines()[-1])
            other, = delivery.claim()
            self.assertNotEqual(abandoned[0], other[0])
            self.assertEqual(delivery.claim(), [])
            MessageDispatch.query.filter_by(id=abandoned[0]).update(
                {"available_at": datetime.utcnow() - timedelta(seconds=1)})
            db.session.commit()
            self.assertEqual(delivery.dispatch_health()["expired_leases"], 1)
            reclaimed, = delivery.claim()
            self.assertEqual(abandoned[0], reclaimed[0])
            self.assertNotEqual(abandoned[1], reclaimed[1])
            self.assertFalse(delivery.process(*abandoned))
            self.assertEqual(delivery.dispatch_health()["expired_leases"], 0)
            db.session.remove()
            # A rollback disables new acceptance while the same worker drains existing jobs.
            app.config["DURABLE_MESSAGING"] = False
            self.assertFalse(delivery.enabled())
            self.assertEqual(delivery.dispatch_health()["pending"], 2)
            self.assertEqual(PrivateMessage.query.count(), 2)
            probe = subprocess.run([sys.executable, "-m", "messaging_operations", "--push", "--postgres", "--prometheus"],
                                   text=True, capture_output=True, timeout=30)
            self.assertEqual(probe.returncode, 0)
            self.assertIn("dino_messaging_pending 2\n", probe.stdout)
            self.assertIn("dino_messaging_provider_pending 0\n", probe.stdout)
            self.assertIn("dino_messaging_sync_dirty_capped 4\n", probe.stdout)
            self.assertNotIn("alice", probe.stdout)
            with self.assertRaises(ValueError):
                message_sync.page("bob", limit=1, expected_account="retired")
            first = message_sync.page("bob", limit=1)
            self.assertTrue(first["has_more"])
            second = message_sync.page("bob", first["cursor"])
            self.assertEqual(len(second["changes"]), 1)
            self.assertNotEqual(first["changes"][0]["message_id"], second["changes"][0]["message_id"])
            with self.assertRaises(ValueError):
                message_sync.page("eve", second["cursor"])
            self.assertEqual(message_sync.page("eve")["changes"], [])
            # Re-reading an old cursor must not attach either side of the
            # private conversation to a new account with the same name.
            for viewer, peer in (("bob", "alice"), ("alice", "bob")):
                replaced = User.query.filter_by(username=peer).one()
                original = replaced.created_at
                replaced.created_at = datetime.utcnow() + timedelta(days=1)
                db.session.commit()
                held = message_sync.page(viewer)["changes"]
                self.assertIn(dict(message_id=mid, key_unavailable=True), held)
                replaced.created_at = original
                db.session.commit()
                restored = message_sync.page(viewer)["changes"]
                from app.services.policy_service import recipient_binding
                self.assertEqual(next(c for c in restored if c["message_id"] == mid)["peer_binding"],
                                 recipient_binding(replaced))
                self.assertTrue(any(c["message_id"] == mid and c.get("encrypted_key") for c in restored))
            delivery.receipts("bob", [mid], True)
            db.session.add(MessageReaction(message_id=mid, message_scope="private", username="bob", emoji="👍"))
            db.session.commit()
            third = message_sync.page("bob", second["cursor"])
            changed, = third["changes"]
            self.assertTrue(changed["read"])
            self.assertEqual(changed["reactions"][0]["emoji"], "👍")
            actor = User.query.filter_by(username="alice").one()
            identity = actor.created_at.isoformat()
            self.assertEqual(delivery.delete_message("alice", "retired", mid, chat_id="bob")[0],
                             "account_unavailable")
            for _ in range(2):
                self.assertIsNone(delivery.delete_message("alice", identity, mid, chat_id="bob")[0])
            # A deleted message must complete without fanout even on a reclaimed lease.
            for claim in (other, reclaimed):
                if db.session.get(MessageDispatch, claim[0]).message_id == mid:
                    self.assertTrue(delivery.process(*claim))
                    self.assertFalse(delivery.process(*claim))
            self.assertEqual(delivery.dispatch_health()["pending"], 1)
            app.config["DURABLE_MESSAGING"] = True
            fourth = message_sync.page("bob", third["cursor"])
            self.assertEqual(fourth["changes"], [dict(message_id=mid, deleted=True)])
            payload = delivery.repo.build_group_message_payload("alice",1,"cipher",encrypted_keys={"alice":"a","bob":"b"},client_message_id="g")
            original_insert = delivery.repo._upsert_group_message

            def check_locks(*args, **kwargs):
                # Independent sessions cannot alter membership, room type or keys between
                # validation and canonical insertion. Roll back each contender independently.
                for statement in (
                    "UPDATE users SET public_key='replacement' WHERE username='bob'",
                    "DELETE FROM group_members WHERE group_id=1 AND user_id=2",
                    "INSERT INTO group_members(group_id,user_id,joined_at) VALUES (1,3,now())",
                    "UPDATE groups SET is_public_room=true WHERE id=1",
                ):
                    with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                        cur.execute("SET LOCAL lock_timeout='150ms'")
                        cur.execute(statement)
                original_insert(*args, **kwargs)

            with patch.object(delivery.repo, "_upsert_group_message", side_effect=check_locks):
                delivery.accept(payload, membership_version=1, member_public_keys={"alice": "key", "bob": "key"})
            group, = message_sync.page("bob", fourth["cursor"])["changes"]
            self.assertEqual(group["encrypted_keys"], {"bob":"b"})
            self.assertIsNone(delivery.receipts("bob", [group["message_id"]], False, incarnation="retired"))
            bob_created = User.query.filter_by(username="bob").one().created_at.isoformat()
            def check_fanout(event, payload, room):
                self.assertEqual(room, delivery.policy_service.messaging_room(
                    User.query.filter_by(username="bob").one()))
                with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                    cur.execute("SET LOCAL lock_timeout='150ms'")
                    cur.execute("DELETE FROM group_members WHERE group_id=1 AND user_id=2")
                with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                    cur.execute("SET LOCAL lock_timeout='150ms'")
                    cur.execute("UPDATE group_messages SET deleted_for_everyone=true WHERE message_id=%s",
                                (group["message_id"],))
            with patch.object(delivery.repo, "record_group_conversation_timestamp"), \
                    patch.object(delivery, "_push"), patch.object(delivery.socketio, "emit", side_effect=check_fanout) as fanout:
                delivery._group(group["message_id"], lambda: True)
                self.assertEqual(fanout.call_count, 2)
            commit_receipts = db.session.commit
            def check_receipt_locks():
                for statement in (
                    "UPDATE users SET is_suspended=true WHERE username='bob'",
                    "DELETE FROM group_members WHERE group_id=1 AND user_id=2",
                ):
                    with self.assertRaises(psycopg2.errors.LockNotAvailable), conn, conn.cursor() as cur:
                        cur.execute("SET LOCAL lock_timeout='150ms'")
                        cur.execute(statement)
                commit_receipts()
            with patch.object(db.session, "commit", side_effect=check_receipt_locks):
                self.assertEqual(len(delivery.receipts("bob", [group["message_id"]], False,
                                                       incarnation=bob_created)), 1)
            from app.models.chat_message_model import GroupMessageRecipient, GroupMessageKeyRecipient
            recipient = GroupMessageRecipient.query.filter_by(message_id=group["message_id"]).one()
            recipient.encrypted_key = None
            db.session.commit()
            fallback = message_sync.page("bob", fourth["cursor"])
            self.assertEqual(fallback["changes"][0]["encrypted_key"], "b")
            GroupMessageKeyRecipient.query.filter_by(recipient_username="bob").delete()
            db.session.commit()
            missing = message_sync.page("bob", fourth["cursor"])
            self.assertEqual(missing["changes"], [dict(message_id=group["message_id"], key_unavailable=True)])
            recipient.encrypted_key = "b"
            db.session.commit()
            repaired = message_sync.page("bob", missing["cursor"])
            self.assertEqual(repaired["changes"][0]["encrypted_key"], "b")
            self.assertEqual(message_sync.page("bob", repaired["cursor"])["changes"], [])
            # Dispatch holds the parent FOR SHARE before locking recipient rows.
            # A receipt waiting to set first-seen must leave the child lockable.
            def first_read():
                with app.app_context():
                    return delivery.receipts("bob", [group["message_id"]], True, incarnation=bob_created)

            with ThreadPoolExecutor(1) as readers:
                with conn, conn.cursor() as cur:
                    cur.execute("SELECT id FROM group_messages WHERE message_id=%s FOR SHARE", (group["message_id"],))
                    reading = readers.submit(first_read)
                    for _ in range(200):
                        cur.execute("SELECT pg_stat_clear_snapshot()")
                        cur.execute("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pg_backend_pid() "
                                    "= ANY(pg_blocking_pids(pid)))")
                        if cur.fetchone()[0]:
                            break
                        time.sleep(.01)
                    else:
                        self.fail("First read did not wait for the group dispatch lock")
                    cur.execute("SELECT id FROM group_message_recipients WHERE message_id=%s "
                                "AND recipient_username='bob' FOR SHARE NOWAIT", (group["message_id"],))
                    self.assertIsNotNone(cur.fetchone())
                self.assertEqual(len(reading.result(timeout=5)), 1)
            refresh_job = MessageDispatch.query.filter_by(kind="group_read").one()
            refresh_job.available_at = datetime(2001, 1, 1)
            db.session.commit()
            refresh_claim, = delivery.claim(limit=1)
            self.assertEqual(refresh_claim[0], refresh_job.id)
            with patch.object(delivery.socketio, "emit") as fanout:
                self.assertTrue(delivery.process(*refresh_claim))
                fanout.assert_called_once_with("groups_updated", {}, room=delivery.policy_service.messaging_room(
                    User.query.filter_by(username="bob").one()))
            GroupMember.query.filter_by(user_id=User.query.filter_by(username="bob").one().id).delete()
            db.session.commit()
            self.assertTrue(message_sync.page("bob", repaired["cursor"])["changes"][0]["deleted"])
            self.assertEqual(delivery.delete_message("bob", User.query.filter_by(username="bob").one()
                             .created_at.isoformat(), group["message_id"], group_id=1, local=True)[0],
                             "not_group_member")
            self.assertIsNone(delivery.delete_message("alice", identity, group["message_id"], group_id=1)[0])
            # Exercise an offline backlog with repeated timestamps and no Redis.
            with conn, conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO private_messages
                    (message_id, sender_username, recipient_username, client_message_id,
                     encrypted_message, encrypted_key, message_type, timestamp, deleted_for_everyone)
                    SELECT 'offline-'||n, 'alice', 'bob', 'offline-'||n, 'cipher', 'b', 'text',
                           timestamp '2026-01-01', false FROM generate_series(1, 2500) n
                """)
            from migrate_messaging_unread import install as install_unread, verify as verify_unread
            expected = delivery.repo.get_private_unread_summary("bob")
            db.session.commit()
            install_unread(conn)
            install_unread(conn)
            app.config["MESSAGING_UNREAD_PROJECTION"] = True
            self.assertEqual(delivery.repo.get_private_unread_summary("bob"), expected)
            self.assertEqual(delivery.repo.get_private_unread_summary("bob", "alice")["alice"], expected["alice"])
            self.assertFalse(delivery.repo.get_private_unread_summary("eve", "alice"))
            db.session.commit()
            conn.autocommit = True
            sql = Path(__file__).resolve().parents[1].joinpath("migrations/messaging_indexes.sql").read_text()
            with conn.cursor() as cur:
                for _ in range(2):
                    for statement in sql.split(";"):
                        if statement.strip():
                            cur.execute(statement)
                cur.execute("""
                    INSERT INTO message_dispatch(message_id, kind, created_at, available_at, completed_at)
                    SELECT 'fixture-'||n, 'private', now(), now(), CASE WHEN n > 100 THEN now() END
                    FROM generate_series(1, 5000) n
                """)
                cur.execute("ANALYZE message_dispatch")
                cur.execute("ANALYZE private_messages")
                cur.execute("ANALYZE messaging_changes")
                plans = {}
                for name, query in {
                    "unread_head": delivery.repo.UNREAD_SUMMARY_SQL.replace(":owner", "'bob'") + " AND c.sender='alice'",
                    "history": """SELECT id FROM private_messages WHERE sender_username='alice'
                                AND recipient_username='bob' AND deleted_for_everyone IS FALSE
                                ORDER BY timestamp DESC, id DESC LIMIT 50""",
                    "contact_head": """SELECT p.timestamp,p.id,p.message_type FROM private_messages p
                                WHERE sender_username='alice' AND recipient_username='bob'
                                AND deleted_for_everyone IS FALSE
                                AND EXISTS (SELECT 1 FROM users u WHERE u.username='bob'
                                    AND u.created_at <= p.timestamp AND u.is_suspended IS FALSE)
                                AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                                    WHERE d.username='bob' AND d.message_id=p.message_id)
                                ORDER BY p.timestamp DESC,p.id DESC LIMIT 1""",
                    "dispatch_claim": """SELECT * FROM message_dispatch WHERE completed_at IS NULL
                                AND available_at <= CURRENT_TIMESTAMP AT TIME ZONE 'UTC'
                                ORDER BY available_at, id LIMIT 16 FOR UPDATE SKIP LOCKED""",
                    "inbox_page": """SELECT p.* FROM private_messages p WHERE recipient_username='bob'
                                AND delivered_at IS NULL AND deleted_for_everyone IS FALSE
                                AND EXISTS (SELECT 1 FROM users u WHERE u.username='bob'
                                    AND u.created_at <= p.timestamp AND u.is_suspended IS FALSE)
                                AND NOT EXISTS (SELECT 1 FROM private_message_user_deletes d
                                    WHERE d.username='bob' AND d.message_id=p.message_id)
                                ORDER BY p.timestamp, p.id LIMIT 50""",
                    "dirty": """SELECT message_id FROM messaging_changes WHERE account_id=2
                                AND position IS NULL ORDER BY message_id LIMIT 51""",
                }.items():
                    cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query)
                    plan = cur.fetchone()[0][0]
                    self.assertIn("Index", json.dumps(plan["Plan"]))
                    if name == "unread_head":
                        self.assertIn("ix_messaging_unread_head", json.dumps(plan["Plan"]))
                        self.assertEqual(plan["Plan"]["Actual Rows"], 1)
                    if name == "contact_head":
                        self.assertEqual(plan["Plan"]["Actual Rows"], 1)
                    if name == "inbox_page":
                        self.assertIn("ix_private_pending_v2", json.dumps(plan["Plan"]))
                        self.assertEqual(plan["Plan"]["Actual Rows"], 50)
                    plans[name] = plan
                print(json.dumps(plans), flush=True)
            self.assertEqual(delivery.repo.projected_contacts("bob", 0, 20), (1, ["alice"]))
            self.assertEqual(delivery.repo.projected_contacts("bob", 1, 20), (1, []))
            self.assertEqual(delivery.repo.visible_contacts("bob", ["alice", "eve"]), {"alice"})
            self.assertEqual(delivery.repo.get_private_unread_summary("bob", contacts=["eve"]), {})
            self.assertEqual(delivery.repo.get_private_unread_summary("bob", contacts=["alice"]), expected)
            snapshot = delivery._contact_snapshot("bob", "alice")
            self.assertGreaterEqual(snapshot["unread_count"], 2500)
            db.session.commit()
            seen = set()
            cursor = None
            for _ in range(60):
                page = message_sync.page("bob", cursor, 50)
                self.assertLessEqual(len(page["changes"]), 50)
                for change in page["changes"]:
                    key = change["message_id"]
                    if key.startswith("offline-"):
                        self.assertFalse(change.get("deleted"))
                        self.assertEqual(change.get("encrypted_key"), "b")
                    self.assertNotIn(key, seen)
                    seen.add(key)
                cursor = page["cursor"]
                if not page["has_more"]:
                    break
            self.assertEqual(len([mid for mid in seen if mid.startswith("offline-")]), 2500)
            self.assertEqual(message_sync.page("bob", cursor)["changes"], [])
            conn.autocommit = False
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE private_messages SET seen_at=now() WHERE message_id='offline-2500'")
                cur.execute("UPDATE private_messages SET seen_at=now() WHERE message_id='offline-2500'")
                cur.execute("UPDATE private_messages SET deleted_for_everyone=true WHERE message_id='offline-2499'")
                cur.execute("""INSERT INTO private_message_user_deletes(message_id,username,deleted_at)
                               VALUES ('offline-2498','bob',now()),('offline-2497','alice',now())""")
            verify_unread(conn)
            self.assertEqual(delivery._contact_snapshot("bob", "alice")["unread_count"], expected["alice"]["count"] - 3)
            db.session.commit()
            with conn, conn.cursor() as cur:
                cur.execute("DELETE FROM private_message_user_deletes WHERE message_id='offline-2498'")
                cur.execute("UPDATE private_messages SET delivered_at=now() WHERE message_id='offline-2497'")
            verify_unread(conn)
            # Hold one publisher after snapshot, commit a competing read, then
            # prove the next worker waits before taking its own snapshot.
            from threading import Event
            entered, release = Event(), Event()
            room = delivery.policy_service.messaging_room(User.query.filter_by(username="bob").one())
            db.session.commit()
            counts = []
            def paused_publish(event, body, **kwargs):
                self.assertEqual(event, "contacts_updated")
                self.assertEqual(kwargs["room"], room)
                if not entered.is_set():
                    entered.set()
                    self.assertTrue(release.wait(5))
                counts.append(body["unread_count"])
            def publish_contact():
                with app.app_context():
                    return delivery._publish_contact("bob", "alice", room, datetime.utcnow())
            with patch.object(delivery.socketio, "emit", side_effect=paused_publish), ThreadPoolExecutor(2) as pool:
                earlier = pool.submit(publish_contact)
                try:
                    self.assertTrue(entered.wait(5))
                    with conn, conn.cursor() as cur:
                        cur.execute("UPDATE private_messages SET seen_at=now() WHERE message_id='offline-40'")
                    later = pool.submit(publish_contact)
                    deadline = time.monotonic() + 1
                    while True:
                        with conn, conn.cursor() as cur:
                            cur.execute("SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted)")
                            if cur.fetchone()[0]:
                                break
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(.01)
                    self.assertEqual(counts, [])
                finally:
                    release.set()
                self.assertTrue(earlier.result())
                self.assertTrue(later.result())
            self.assertEqual(counts, [expected["alice"]["count"] - 2, expected["alice"]["count"] - 3])
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE private_messages SET seen_at=NULL WHERE message_id='offline-40'")
            verify_unread(conn)
            # Concurrent readers must not decrement a shared count twice.
            def mark_seen(index):
                with closing(psycopg2.connect(url)) as other, other, other.cursor() as cur:
                    cur.execute("SET LOCAL statement_timeout='5s'")
                    cur.execute("UPDATE private_messages SET seen_at=now() WHERE message_id=%s",
                                ("offline-" + str(index),))
            with ThreadPoolExecutor(max_workers=4) as executor:
                list(executor.map(mark_seen, list(range(1, 21)) * 2))
            verify_unread(conn)
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE users SET is_suspended=true WHERE username='bob'")
            self.assertEqual(delivery.repo.get_private_unread_summary("bob"), {})
            self.assertIsNone(delivery._contact_snapshot("bob", "alice"))
            self.assertIsNone(delivery._contact_snapshot("alice", "bob"))
            db.session.commit()
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE users SET is_suspended=false WHERE username='bob'")
            projected = delivery.repo.get_private_unread_summary("bob")
            self.assertEqual(projected["alice"]["count"], expected["alice"]["count"] - 22)
            snapshots = [delivery._contact_snapshot(*pair) for pair in (("bob", "alice"), ("alice", "bob"))]
            app.config["MESSAGING_UNREAD_PROJECTION"] = False
            self.assertEqual(delivery.repo.get_private_unread_summary("bob"), projected)
            self.assertEqual(snapshots, [delivery._contact_snapshot(*pair)
                                         for pair in (("bob", "alice"), ("alice", "bob"))])
            self.assertEqual(snapshots[0]["unread_count"], projected["alice"]["count"])
            db.session.commit()
            self.check_contacts(conn, url, app)
            # Simulate cache loss on a live local Redis restart. Capture only Socket.IO calls,
            # without a gateway or real provider credentials. Keep this last to isolate fixture jobs.
            with tempfile.TemporaryDirectory() as work:
                path = str(Path(work) / "redis.sock")
                client = redis.Redis(unix_socket_path=path, socket_timeout=.5)
                with isolated_redis(path, client):
                    from app.services.dispatch_broker import DispatchRedisManager, BrokerPublishFailed
                    from flask_socketio import SocketIO
                    publisher = SocketIO()
                    manager = DispatchRedisManager("unix://" + path)
                    publisher.init_app(None, client_manager=manager, async_mode="threading")
                    with self.assertRaises(BrokerPublishFailed):
                        publisher.emit("contacts_updated", {"unread_count": 1}, room="fixture")
                    with self.assertRaises(BrokerPublishFailed), manager.publication_batch():
                        publisher.emit("groups_updated", {}, room="fixture")
                    with client.pubsub() as subscriber:
                        subscriber.subscribe("flask-socketio")
                        self.assertEqual(subscriber.get_message(timeout=2)["type"], "subscribe")
                        publisher.emit("contacts_updated", {"unread_count": 2}, room="fixture")
                        wire = json.loads(subscriber.get_message(timeout=2)["data"])
                        self.assertEqual(wire["event"], "contacts_updated")
                        self.assertEqual(wire["room"], "fixture")
                        self.assertEqual(wire["data"], [{"unread_count": 2}])
                        with manager.publication_batch():
                            for index in range(35):
                                publisher.emit("groups_updated", {"index": index}, room="fixture")
                        for index in range(35):
                            wire = json.loads(subscriber.get_message(timeout=2)["data"])
                            self.assertEqual(wire["data"], [{"index": index}])
                        with self.assertRaises(ValueError), manager.publication_batch():
                            publisher.emit("groups_updated", {}, room="fixture")
                            raise ValueError("aborted before flush")
                        self.assertIsNone(subscriber.get_message(timeout=.05))
                    with patch.object(manager.redis, "publish", side_effect=redis.exceptions.TimeoutError) as publish:
                        with self.assertRaises(BrokerPublishFailed):
                            publisher.emit("contacts_updated", {"unread_count": 3}, room="fixture")
                        publish.assert_called_once()
                    manager.redis.close()
                    from messaging_operations import legacy_depths, drain_pending, legacy_health, configure_queues, reconcile_claim
                    from app.services import async_task_service as tasks
                    from app import socket_events as events
                    with patch.object(events, "_presence_client", return_value=client):
                        key = events._presence_connections_key("bob")
                        client.sadd(key, "remote:renewed", "remote:foreign", *["old:" + str(i) for i in range(205)])
                        client.setex(events._presence_connection_token_key("remote:foreign"), 75, "eve")
                        members = client.smembers
                        def renew_after_snapshot(name):
                            snapshot = members(name)
                            client.setex(events._presence_connection_token_key("remote:renewed"), 75, "bob")
                            events._refresh_presence_connection("bob", "fresh")
                            return snapshot
                        with patch.object(client, "smembers", side_effect=renew_after_snapshot):
                            self.assertEqual(events._cleanup_user_connection_tokens("bob"), 2)
                        self.assertEqual(events._account_socket_ids("bob"), {"renewed"})
                        self.assertTrue(client.sismember(events.PRESENCE_ONLINE_USERS_KEY, "bob"))
                        events._set_user_offline("bob", "fresh")
                        client.delete(events._presence_connection_token_key("remote:renewed"))
                        events._cleanup_online_presence_sample()
                        self.assertFalse(client.sismember(events.PRESENCE_ONLINE_USERS_KEY, "bob"))
                    with patch.dict(app.config, DURABLE_MESSAGING=False, ASYNC_TASK_RETAIN_CLAIMS=True), \
                            patch.object(tasks, "redis_client", client):
                        configure_queues(app, dict(ASYNC_TASK_QUEUE_NAME="custom-ready",
                            ASYNC_TASK_RETRY_QUEUE_NAME="custom-retry", ASYNC_TASK_FAILED_QUEUE_NAME="custom-failed"))
                        self.assertEqual(tasks._inflight_name(), "custom-ready:inflight")
                        self.assertTrue(tasks._durable_worker())
                        client.rpush("custom-ready", "invalid")
                        self.assertFalse(tasks.process_one_pending_task(block_timeout_seconds=0))
                        self.assertEqual(client.llen("custom-failed"), 1)
                        now = client.time()[0]
                        client.zadd("custom-ready:inflight", {"held-envelope": now - 601})
                        client.zadd("custom-retry", {"overdue-envelope": now - 400, "future": now + 60})
                        health = legacy_health(client)
                        self.assertEqual(health["legacy_inflight"], 1)
                        self.assertEqual(health["legacy_failed"], 1)
                        self.assertGreaterEqual(health["legacy_oldest_claim_seconds"], 601)
                        self.assertGreaterEqual(health["legacy_retry_overdue_seconds"], 400)
                        self.assertTrue(all(type(value) is int for value in health.values()))
                        self.assertEqual(client.zcard("custom-ready:inflight"), 1)
                        self.assertEqual(client.zcard("custom-retry"), 2)
                    client.set("prior", "1")
                    empty = dict(pending=0, provider_pending=0)
                    self.assertFalse(drain_pending(dict(empty, **legacy_depths(client))))
                    for field in empty:
                        self.assertTrue(drain_pending(dict(empty, **legacy_depths(client)) | {field: 1}))
                    with patch.object(tasks, "redis_client", client):
                        envelope = json.dumps(dict(task_id="disposable", task_type=tasks.TASK_TYPE_WEB_PUSH,
                                                   payload={}, attempt=0))
                        client.rpush(tasks._queue_name(), envelope, envelope)
                        # Simulate termination after claim. Identical envelopes have distinct fences.
                        abandoned = tasks._claim_ready(0)
                        current = tasks._claim_ready(0)
                        self.assertNotEqual(abandoned, current)
                        self.assertTrue(tasks._settle_claim(current, "done"))
                        self.assertFalse(tasks._settle_claim(current, "retry", envelope, 0))
                        self.assertEqual(legacy_depths(client)["legacy_inflight"], 1)
                        self.assertTrue(drain_pending(dict(empty, **legacy_depths(client))))
                        client.set(tasks._failed_queue_name(), "wrong-type")
                        with self.assertRaises(redis.ResponseError):
                            tasks._settle_claim(abandoned, "failed", envelope)
                        self.assertEqual(client.zcard(tasks._inflight_name()), 1)
                        client.delete(tasks._failed_queue_name())
                        self.assertTrue(tasks._settle_claim(abandoned, "failed", envelope))
                        self.assertEqual(client.lpop(tasks._failed_queue_name()), envelope.encode())
                        client.rpush(tasks._queue_name(), envelope)
                        with patch.object(tasks, "_process_task", side_effect=RuntimeError):
                            self.assertTrue(tasks.process_one_pending_task(block_timeout_seconds=0))
                        self.assertEqual(legacy_depths(client)["legacy_inflight"], 0)
                        retry, = client.zrange(tasks._retry_queue_name(), 0, -1)
                        self.assertEqual(json.loads(retry)["attempt"], 1)
                        client.zadd(tasks._retry_queue_name(), {retry: 1})
                        with patch.object(tasks, "_process_task") as handler:
                            self.assertTrue(tasks.process_one_pending_task(block_timeout_seconds=0))
                            handler.assert_called_once()
                        self.assertFalse(drain_pending(dict(empty, **legacy_depths(client))))
                        client.rpush(tasks._queue_name(), envelope, envelope)
                        for _ in range(2):
                            self.assertIsNotNone(tasks._claim_ready(0))
                        queue = tasks._inflight_name()
                        member, score = client.zrange(queue, 0, 0, withscores=True)[0]
                        evidence = dict(queue=queue, rank=0, claimed_at=int(score),
                                        claim_id=member[:32].decode(), task_id="disposable")
                        self.assertTrue(reconcile_claim(client, evidence))
                        self.assertFalse(reconcile_claim(client, evidence, completed=True))
                        evidence.update(effect_confirmed=True, quiesced=True)
                        for invalid in [dict(task_id="other"), dict(rank=1), dict(queue="other"),
                                        dict(claimed_at=int(score)+1), dict(quiesced=False)]:
                            self.assertFalse(reconcile_claim(client, evidence | invalid, completed=True))
                        self.assertEqual(client.zcard(queue), 2)
                        self.assertTrue(reconcile_claim(client, evidence, completed=True))
                        self.assertFalse(reconcile_claim(client, evidence, completed=True))
                        self.assertEqual(client.zcard(queue), 1)
                        self.assertEqual(client.llen(tasks._queue_name()), 0)
                        other, = client.zrange(queue, 0, -1)
                        self.assertTrue(tasks._settle_claim(other, "done"))
                        client.rpush(tasks._queue_name(), envelope, envelope)
                        with patch.object(tasks, "_process_task", side_effect=RuntimeError), \
                                patch.object(tasks, "_retry_envelope", return_value=(json.loads(envelope), time.time()+3600)) as retry:
                            for _ in range(2):
                                self.assertTrue(tasks.process_one_pending_task(block_timeout_seconds=0))
                            self.assertEqual(retry.call_count, 2)
                        self.assertEqual(client.zcard(tasks._retry_queue_name()), 2)
                        client.delete(tasks._retry_queue_name())
                        # A rejected destination write must leave the retry intact.
                        client.set(tasks._queue_name(), "wrong-type")
                        client.zadd(tasks._retry_queue_name(), {"first": 1})
                        tasks._promote_due_retry_tasks()
                        self.assertEqual(client.zcard(tasks._retry_queue_name()), 1)
                        client.delete(tasks._queue_name())
                        client.zadd(tasks._retry_queue_name(), {str(i): 1 for i in range(201)})
                        client.zadd(tasks._retry_queue_name(), {"future": time.time() + 3600})
                        def promote(_):
                            with app.app_context():
                                tasks._promote_due_retry_tasks(max_items=1000)
                        with ThreadPoolExecutor(max_workers=2) as pool:
                            list(pool.map(promote, range(2)))
                        self.assertEqual(client.llen(tasks._queue_name()), 200)
                        tasks._promote_due_retry_tasks()
                        drained = [client.lpop(tasks._queue_name()).decode() for _ in range(202)]
                        self.assertEqual(set(drained), {"first"} | {str(i) for i in range(201)})
                        self.assertEqual(client.zcard(tasks._retry_queue_name()), 1)
                        self.assertTrue(drain_pending(dict(empty, **legacy_depths(client))))
                        client.zadd(tasks._retry_queue_name(), {"future": 1})
                        tasks._promote_due_retry_tasks()
                        self.assertEqual(client.lpop(tasks._queue_name()), b"future")
                        self.assertFalse(drain_pending(dict(empty, **legacy_depths(client))))
                    client.rpush(tasks._queue_name(), "fixture")
                    client.zadd(tasks._retry_queue_name(), {"fixture": 500})
                    client.rpush(tasks._failed_queue_name(), "fixture")
                    depths = legacy_depths(client)
                    self.assertEqual(depths, dict(legacy_ready=1, legacy_delayed=1, legacy_failed=1, legacy_inflight=0))
                    self.assertTrue(drain_pending(dict(empty, **depths)))
                    self.assertEqual(legacy_depths(client), depths)
                with self.assertRaises(redis.ConnectionError):
                    legacy_depths(client)
                unavailable = subprocess.run([sys.executable, "-m", "messaging_operations", "--check-drain"],
                    env=dict(os.environ, REDIS_HOST="127.0.0.1", REDIS_PORT="1"), capture_output=True,
                    text=True, timeout=30)
                self.assertEqual(unavailable.returncode, 3, unavailable.stderr)
                self.assertEqual(unavailable.stdout, "")
                with patch.object(delivery.repo, "redis_client", client), \
                        patch.object(delivery.socketio, "emit") as emit, patch.object(delivery, "_push"):
                    retry_mid = send("redis-down")
                    self.assertEqual(send("redis-down"), retry_mid)
                    job = MessageDispatch.query.filter_by(message_id=retry_mid).one()
                    job.available_at = datetime(2001, 1, 1)
                    db.session.commit()
                    claim, = delivery.claim(limit=1)
                    self.assertFalse(delivery.process(*claim))
                    emit.assert_not_called()
                    db.session.refresh(job)
                    self.assertIsNone(job.completed_at)
                    self.assertIsNone(job.lease)
                    self.assertEqual(job.error_class, "ConnectionError")
                    job.available_at = datetime(2001, 1, 1)
                    db.session.commit()
                    with isolated_redis(path, client):
                        self.assertIsNone(client.get("prior"))
                        retry, = delivery.claim(limit=1)
                        self.assertEqual(retry[0], claim[0])
                        self.assertTrue(delivery.process(*retry))
                        self.assertIsNotNone(client.zscore("contact_ts:bob", "alice"))
                        self.assertEqual([call.args[1]["message_id"] for call in emit.call_args_list
                                          if call.args[0] == "new_message"], [retry_mid])
                        self.assertFalse(delivery.process(*claim))
                        self.assertEqual(PrivateMessage.query.filter_by(message_id=retry_mid).count(), 1)
                        # A committed read must refresh the other recipient devices,
                        # even after the initial delivery worker has completed.
                        emit.reset_mock()
                        self.assertEqual(len(delivery.receipts("bob", [retry_mid], True)), 1)
                        db.session.refresh(job)
                        self.assertIsNone(job.completed_at)
                        self.assertEqual(job.attempts, 0)
                        job.available_at = datetime(2001, 1, 1)
                        db.session.commit()
                        refreshed, = delivery.claim(limit=1)
                        self.assertEqual(refreshed[0], claim[0])
                        self.assertTrue(delivery.process(*refreshed))
                        self.assertEqual([call.args[0] for call in emit.call_args_list],
                                         ["contacts_updated", "contacts_updated"])
                        self.assertEqual(delivery.receipts("bob", [retry_mid], True), [])
                        db.session.refresh(job)
                        self.assertIsNotNone(job.completed_at)
                        self._rehearse_backfill(client)
            db.session.remove()
            db.engine.dispose()

    def _rehearse_backfill(self, client):
        import migrate_chat_message_persistence as migration
        from app.models.chat_message_model import (
            GroupMessage, GroupMessageRecipient, MessageDispatch, PrivateMessage,
        )

        repo = migration.repo
        jobs = MessageDispatch.query.count()
        private = repo.build_message_payload("alice", "fixture", "wrapped", client_message_id="legacy-p")
        group = repo.build_group_message_payload("alice", 1, "fixture",
                encrypted_keys={"bob": "wrapped"}, client_message_id="legacy-g")
        key = repo._inbox_index_payload_key("bob")
        mid = private["message_id"]
        gid = group["message_id"]
        client.hset(key, mid, json.dumps(private))
        # A later malformed list item must roll back earlier hash inserts in this batch.
        legacy = "group_user_inbox:bob:1"
        client.rpush(legacy, json.dumps(dict(group, group_id=2)))
        with patch.object(migration, "redis_client", client):
            with self.assertRaisesRegex(RuntimeError, "Missing canonical"):
                migration.backfill(verify_only=True)
            with self.assertRaisesRegex(ValueError, "group scope"):
                migration.backfill()
            self.assertIsNone(PrivateMessage.query.filter_by(message_id=mid).first())
            client.lset(legacy, 0, json.dumps(group))
            sources = client.hget(key, mid), client.lindex(legacy, 0)
            self.assertEqual(migration.backfill(), dict(private=1, group=1, recipients=1, checked=2))
            for verify in (True, False):
                self.assertEqual(migration.backfill(verify_only=verify),
                                 dict(private=0, group=0, recipients=0, checked=2))
            self.assertTrue(sources == (client.hget(key, mid), client.lindex(legacy, 0)))
            for model, payload in ((PrivateMessage, private), (GroupMessage, group)):
                row = model.query.filter_by(message_id=payload["message_id"]).one()
                self.assertEqual(row.timestamp, repo._parse_optional_iso_datetime(payload["timestamp"]))
            recipient = GroupMessageRecipient.query.filter_by(message_id=gid).one()
            self.assertEqual(recipient.recipient_username, "bob")
            self.assertTrue(recipient.encrypted_key == group["encrypted_keys"]["bob"])
            self.assertEqual(MessageDispatch.query.count(), jobs)

            # The hash above occupies the first slot. A failure on the second
            # LRANGE page rolls back only the tail of the current SQL batch.
            records = [repo.build_message_payload("alice", "fixture", "wrapped",
                       client_message_id=f"resume-{i}") for i in range(201)]
            inbox = "inbox:bob"
            client.rpush(inbox, *(json.dumps(row) for row in records), json.dumps(dict(private, to="eve")))
            with self.assertRaisesRegex(ValueError, "private scope"):
                migration.backfill()
            migration.db.session.remove()
            imported = PrivateMessage.query.filter(PrivateMessage.client_message_id.like("resume-%"))
            self.assertEqual(imported.count(), 199)
            client.lset(inbox, -1, json.dumps(private))
            self.assertEqual(migration.backfill(), dict(private=2, group=0, recipients=0, checked=204))
            self.assertEqual(migration.backfill(verify_only=True)["checked"], 204)
            self.assertEqual(imported.count(), 201)
            self.assertEqual(client.llen(inbox), 202)
            self.assertEqual(MessageDispatch.query.count(), jobs)


if __name__ == "__main__":
    unittest.main()
