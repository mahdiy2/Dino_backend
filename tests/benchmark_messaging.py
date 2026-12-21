"""Loopback-only Socket.IO benchmark. Run as a module, in a fresh interpreter."""
import argparse
import asyncio
import json
import math
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import threading
from collections import Counter, defaultdict, deque
from contextlib import ExitStack
from pathlib import Path

import pgserver
import psutil
import redis
import socketio


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def server():
    if args.gunicorn:
        from gunicorn.app.base import BaseApplication

        class BenchmarkGateway(BaseApplication):
            def load_config(self):
                self.cfg.set("bind", ["127.0.0.1:" + os.environ["BENCH_PORT"]])
                self.cfg.set("worker_class", "gthread")
                self.cfg.set("threads", args.users + 8)
                self.cfg.set("worker_connections", args.users + 32)
                self.cfg.set("workers", 1)
                self.cfg.set("graceful_timeout", 5)

            def load(self):
                return build_gateway()

        BenchmarkGateway().run()
    else:
        build_gateway()


def build_gateway():
    from app import create_app
    from app.db import db
    from app.extensions.extensions import socketio as gateway
    from app.models.user_model import User
    from app.models.group_model import Group, GroupMember
    from flask_jwt_extended import create_access_token
    from sqlalchemy import event

    app = create_app()
    fixture = None
    if args.uploads:
        from tests.messaging_upload_probe import FixtureStorage
        from app.services import message_service
        fixture = FixtureStorage(Path(os.environ["BENCH_FILE"]).parent)
        message_service.get_minio_client = lambda: fixture
        app.config.update(MEDIA_LOCAL_FALLBACK_ENABLED=False, MEDIA_CONTENT_SNIFFING_ENABLED=True)
    if args.nginx and os.environ.get("BENCH_SECONDARY") == "1":
        from tests.messaging_proxy_probe import pause_after_commit
        pause_after_commit()
    with app.app_context():
        if os.environ.get("BENCH_SECONDARY") != "1":
            users = [User(username=f"bench{i}", password_hash="disabled", public_key="fixture")
                     for i in range(args.users)]
            db.session.add_all(users)
            db.session.flush()
            group = Group(name="bench", creator_id=users[0].id)
            db.session.add(group)
            db.session.flush()
            db.session.add_all(GroupMember(group_id=group.id, user_id=u.id) for u in users[:args.group])
            db.session.commit()
            tokens = [create_access_token(identity=u.username) for u in users]
            if args.bound or args.rollout_probe:
                from app.services.policy_service import recipient_binding
                Path(os.environ["BENCH_FILE"]).with_suffix(".peers").write_text(
                    json.dumps([recipient_binding(u) for u in users]))
        else:
            tokens = []
        stats = [0, 0.0, 0]
        from flask import has_request_context, request
        holds = defaultdict(list)
        slow_sql = defaultdict(lambda: [0, 0.0, 0.0])
        lock = threading.Lock()

        @event.listens_for(db.engine, "checkout")
        def checkout(connection, record, proxy):
            kind = getattr(request, "event", {}).get("message", "http") if has_request_context() else "worker"
            record.info["bench"] = kind, time.monotonic()
            with lock:
                stats[2] = max(stats[2], db.engine.pool.checkedout())

        @event.listens_for(db.engine, "checkin")
        def checkin(connection, record):
            sample = record.info.pop("bench", None)
            if sample:
                kind, started = sample
                with lock:
                    holds[kind].append((time.monotonic() - started) * 1000)

        @event.listens_for(db.engine, "before_cursor_execute")
        def start(conn, cursor, statement, params, ctx, many):
            ctx.started = time.monotonic()
        @event.listens_for(db.engine, "after_cursor_execute")
        def end(conn, cursor, statement, params, ctx, many):
            duration = time.monotonic() - ctx.started
            # Fixed categories only. Never export SQL text, parameters or identifiers.
            with lock:
                stats[0] += 1
                stats[1] += duration
                if duration >= .010:
                    kind = getattr(request, "event", {}).get("message", "http") if has_request_context() else "worker"
                    category = next((name for name in ("FOR UPDATE", "FOR SHARE", "UPDATE", "INSERT", "SELECT")
                                     if name in statement), "other")
                    bucket = slow_sql[f"{kind}/{category}"]
                    bucket[0] += 1
                    bucket[1] += duration
                    bucket[2] = max(bucket[2], duration)
        @app.get("/bench")
        def metrics():
            with lock:
                summary = {
                    kind: dict(count=len(values), p95_ms=round(sorted(values)[math.ceil(.95*len(values))-1], 2),
                               max_ms=round(max(values), 2))
                    for kind, values in holds.items()
                }
                return dict(upload_writes=fixture.writes if fixture else 0, upload_bytes=fixture.bytes if fixture else 0,
                            sql=stats.copy(), mode=gateway.async_mode, pid=os.getpid(), holds=summary,
                            slow_sql={key: dict(count=count, total_ms=round(total*1000, 2), max_ms=round(peak*1000, 2))
                                      for key, (count, total, peak) in slow_sql.items()})
        Path(os.environ["BENCH_FILE"]).write_text(json.dumps(tokens))
    if app.config["DURABLE_MESSAGING"] and not args.external_worker:
        from app.services.durable_messaging import drain
        def worker():
            while True:
                with app.app_context():
                    count = drain()
                gateway.sleep(.025 if not count else .001)
        gateway.start_background_task(worker)
    if args.gunicorn:
        return app
    gateway.run(app, host="127.0.0.1", port=int(os.environ["BENCH_PORT"]), allow_unsafe_werkzeug=True)


async def probe_routing(clients):
    """Use a separate publisher process to evict a real gateway WebSocket."""
    from run_message_worker import worker_app
    from app.socket_events import evict_user_from_group_room, disconnect_account_sockets
    from app.extensions.extensions import socketio as publisher

    worker_app()
    events = asyncio.Queue()
    clients[0].on("routing_probe", events.put_nowait)
    publisher.emit("routing_probe", "before", room="group_1")
    assert await asyncio.wait_for(events.get(), 5) == "before"
    assert evict_user_from_group_room("bench0", 1, notify=False) == 1
    publisher.emit("routing_probe", "unexpected", room="group_1")
    publisher.emit("routing_probe", "barrier", room="bench0")
    assert await asyncio.wait_for(events.get(), 5) == "barrier"
    disconnect_account_sockets("bench0")
    for _ in range(100):
        if not clients[0].connected:
            break
        await asyncio.sleep(.05)
    assert not clients[0].connected and all(c.connected for c in clients[1:])


async def broker_recovery(urls, tokens, cache, restart, broker):
    """Run separately from latency benchmarks. Only the harness owns these processes."""
    import psycopg2
    from contextlib import closing
    from migrate_messaging_sync import install

    sender, recipient = (socketio.AsyncClient(reconnection=False) for _ in range(2))
    ack, live, changes, receipts = (asyncio.Queue() for _ in range(4))
    sender.on("message_sent", ack.put_nowait)
    recipient.on("new_message", live.put_nowait)
    recipient.on("changes_v2", changes.put_nowait)
    recipient.on("receipts_confirmed_v2", receipts.put_nowait)

    async def until(predicate, label):
        for _ in range(300):
            if predicate():
                return
            await asyncio.sleep(.05)
        raise RuntimeError("Timed out waiting for " + label)

    def subscribed():
        try:
            return sum(n for _, n in cache.pubsub_numsub(*cache.pubsub_channels())) >= len(urls)
        except redis.RedisError:
            return False

    async def send(cid):
        await sender.emit("send_message", dict(to="bench1", message="cipher", encrypted_key="wrapped",
                                               client_message_id=cid))
        result = await asyncio.wait_for(ack.get(), 12)
        assert result["client_message_id"] == cid
        return result["message_id"]

    with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as conn:
        install(conn)
        conn.autocommit = True
        def jobs():
            with conn.cursor() as cur:
                cur.execute("""SELECT count(*), count(*) FILTER (WHERE completed_at IS NULL),
                    count(*) FILTER (WHERE error_class IS NOT NULL), max(attempts) FROM message_dispatch""")
                return cur.fetchone()
        try:
            for i, client in enumerate((sender, recipient)):
                await client.connect(urls[i], auth={"token": tokens[i]}, transports=["websocket"], wait_timeout=10)
            await until(subscribed, "gateway subscriptions")
            broker.terminate()
            await asyncio.to_thread(broker.wait, 5)
            first = await send("during")
            assert await send("during") == first
            await until(lambda: jobs()[:3] == (1, 1, 1), "durable failed publication")
            assert live.empty()
            restart()
            await until(subscribed, "Redis resubscription")
            await until(lambda: jobs()[:2] == (1, 0), "worker replay")
            attempts = jobs()[3]
            assert attempts >= 2
            # A publish can succeed before subscribers reconnect. SQL sync must
            # recover the same ID whether or not a live event was received.
            await recipient.emit("sync_v2", {})
            page = await asyncio.wait_for(changes.get(), 10)
            assert [row["message_id"] for row in page["changes"] if row.get("encrypted_key")] == [first]
            second = await send("after")
            received = []
            while second not in received:
                received.append((await asyncio.wait_for(live.get(), 10))["message_id"])
            assert set(received) <= {first, second} and first != second
            await recipient.emit("receipts_v2", dict(read=True, message_ids=[first, second], sync_v2=True))
            confirmation = await asyncio.wait_for(receipts.get(), 10)
            assert confirmation["read"] and set(confirmation["message_ids"]) == {first, second}
            await until(lambda: jobs()[:2] == (2, 0), "dispatch completion")
            with conn.cursor() as cur:
                cur.execute("""SELECT message_id FROM private_messages WHERE delivered_at IS NOT NULL
                               AND seen_at >= delivered_at AND recipient_username='bench1'""")
                assert sorted(row[0] for row in cur) == sorted([first, second])
            print(json.dumps(dict(broker_restart=True, gateways=len(urls), canonical=2,
                duplicate_ack_reconciled=True, outage_dispatch_attempts=attempts,
                outage_live_events=received.count(first), outage_sync_recovered=True,
                post_restart_live=True, read_confirmed=2, pending=0)), flush=True)
        finally:
            await asyncio.gather(sender.disconnect(), recipient.disconnect())


async def load(urls, tokens, cache, bindings=None, workers=()):
    import requests
    import psycopg2
    clients, sent, accepted, delivered = [], {}, {}, {}
    duplicates = 0
    disconnected = Counter()
    storm = None
    send_lag = []
    errors = Counter()
    def submission_error(data):
        code = data.get("code") if isinstance(data, dict) else None
        known = ("database_unavailable", "group_send_failed", "receipts_busy", "invalid_receipts",
                 "account_unavailable", "recipient_changed", "recipient_unverified", "bound_messaging_unavailable")
        errors[code if code in known else "other"] += 1


    async def disconnect_idle():
        await asyncio.gather(*(client.disconnect() for client in clients[-args.disconnect_idle:]))

    confirmed = set()
    requested = set()
    pending_reads = defaultdict(list)
    read_batches = 0
    retry_reads = deque()
    replayed_reads = 0
    ignored_confirmations = 0

    async def flush_reads():
        # Swap first. Incoming events during emit belong to the next batch.
        nonlocal pending_reads, read_batches, replayed_reads
        now = time.monotonic()
        while retry_reads and retry_reads[0][0] <= now:
            _, i, chunk = retry_reads.popleft()
            for mid in chunk:
                if (i, mid, True) not in confirmed:
                    pending_reads[i].append(mid)
                    replayed_reads += 1
        batches, pending_reads = pending_reads, defaultdict(list)
        for i, ids in batches.items():
            for offset in range(0, len(ids), 50):
                chunk = ids[offset:offset+50]
                requested.update((i, mid, True) for mid in chunk)
                await clients[i].emit("receipts_v2", dict(read=True, message_ids=chunk, sync_v2=True))
                read_batches += 1
                if args.retry_reads:
                    retry_reads.append((time.monotonic() + 5, i, chunk))

    def receipt_confirmation(i):
        def receive(data):
            if data.get("username") != f"bench{i}" or not isinstance(data.get("read"), bool):
                errors["invalid_confirmation"] += 1
                return
            nonlocal ignored_confirmations
            if args.lose_first_read_ack and not ignored_confirmations and data["read"]:
                ignored_confirmations += 1
                return
            confirmed.update((i, mid, data["read"]) for mid in data["message_ids"])
        return receive

    group_hints = Counter()
    def notification(i):
        def receive(data):
            if data.get("group_id") is not None:
                group_hints[(data["message_id"], i, data["group_id"])] += 1
        return receive

    wire_ids = set()
    senders = set()
    def ack(data):
        accepted.setdefault(data["client_message_id"], (time.monotonic(), data["message_id"]))
    def receiver(i):
        def receive(data):
            nonlocal duplicates
            key = data.get("client_message_id"), i
            wire_ids.add((*key, data.get("message_id")))
            if key in delivered:
                duplicates += 1
            elif args.live_reads:
                pending_reads[i].append(data["message_id"])
            delivered.setdefault(key, time.monotonic())
        return receive
    try:
        for i, token in enumerate(tokens):
            client = socketio.AsyncClient(reconnection=False)
            client.on("new_notification", notification(i))
            client.on("message_error", submission_error)
            client.on("receipts_confirmed_v2", receipt_confirmation(i))
            client.on("disconnect", lambda reason=None: disconnected.update([str(reason)]))
            for name in ("message_sent", "group_message_sent"):
                client.on(name, ack)
            for name in ("new_message", "new_group_message"):
                client.on(name, receiver(i))
            await client.connect(urls[i % len(urls)], auth={"token": token}, transports=["websocket"], wait_timeout=10)
            clients.append(client)
        reconnect_ms = None
        if args.reconnect:
            await asyncio.gather(*(client.disconnect() for client in clients))
            if sum(disconnected.values()) != len(clients):
                raise RuntimeError("Incomplete planned disconnect")
            disconnected.clear()
            started = time.monotonic()
            await asyncio.gather(*(client.connect(urls[(i+1) % len(urls)], auth={"token": tokens[i]},
                transports=["websocket"], wait_timeout=15) for i, client in enumerate(clients)))
            reconnect_ms = round((time.monotonic() - started) * 1000, 2)
        def metrics():
            samples = [requests.get(url + "/bench", timeout=10).json() for url in urls]
            if len(samples) == 1:
                return dict(samples[0], pids=[samples[0]["pid"]])
            return dict(sql=[sum(s["sql"][i] for s in samples) for i in range(2)] +
                            [max(s["sql"][2] for s in samples)],
                        holds={str(i): s["holds"] for i, s in enumerate(samples)},
                        slow_sql={str(i): s["slow_sql"] for i, s in enumerate(samples)},
                        upload_writes=sum(s["upload_writes"] for s in samples),
                        upload_bytes=sum(s["upload_bytes"] for s in samples),
                        mode=samples[0]["mode"], pids=[s["pid"] for s in samples])
        upload_task = None
        if args.uploads:
            from tests import messaging_upload_probe
            upload_path = messaging_upload_probe.prepare(Path(os.environ["BENCH_FILE"]).parent, args.upload_mib)
        before = metrics()
        procs = [psutil.Process(pid) for pid in before["pids"]]
        worker_cpu = sum(sum(proc.cpu_times()[:2]) for proc in workers)
        info = cache.info()
        cpu = sum(sum(proc.cpu_times()[:2]) for proc in procs)
        start = time.monotonic()
        expected = set()
        next_sample = start + args.sample_seconds
        # Keep bounded aggregates even when the disposable log is discarded.
        # The client retains reconciliation sets, so measure it separately.
        driver = psutil.Process()
        sample_count = 0
        first_sample = {}
        last_sample = {}
        peak_sample = {}

        def sample():
            from contextlib import closing
            with closing(psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=3)) as conn, conn.cursor() as cur:
                cur.execute("""SELECT count(*), count(*) FILTER (WHERE state='idle in transaction'),
                                count(*) FILTER (WHERE wait_event_type='Lock'),
                                extract(epoch from coalesce(max(clock_timestamp()-xact_start),interval '0'))::float
                                FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()""")
                connections, idle_tx, waiting, oldest = cur.fetchone()
                cur.execute("""SELECT wait_event, count(*) FROM pg_stat_activity
                               WHERE datname=current_database() AND wait_event_type='Lock' GROUP BY wait_event""")
                lock_events = dict(cur.fetchall())
                cur.execute("""SELECT kind, count(*) FROM message_dispatch
                               WHERE completed_at IS NULL GROUP BY kind""")
                pending_by_kind = dict(cur.fetchall())
                cur.execute("""SELECT count(*),count(*) FILTER (WHERE error_class IS NOT NULL),
                                extract(epoch from coalesce(now() at time zone 'UTC'-min(created_at),interval '0'))::float
                                FROM message_dispatch WHERE completed_at IS NULL""")
                pending, retrying, oldest_job = cur.fetchone()
            redis_start = time.monotonic()
            cache.ping()
            return dict(driver_rss_mb=driver.memory_info().rss // 2**20,
                        lock_events=lock_events, pending_by_kind=pending_by_kind,
                        pg_connections=connections, idle_in_tx=idle_tx, lock_waiters=waiting,
                        oldest_tx_s=oldest, pending=pending, retrying=retrying, oldest_job_s=oldest_job,
                        redis_ping_ms=round((time.monotonic()-redis_start)*1000, 2),
                        worker_rss_mb=sum(proc.memory_info().rss for proc in workers)//2**20,
                        pool_holds=metrics()["holds"], rss_mb=sum(proc.memory_info().rss for proc in procs)//2**20)

        sample_task = None
        if args.uploads:
            upload_task = asyncio.create_task(messaging_upload_probe.run(
                upload_path, urls, tokens, args.uploads, args.group))
        next_read = start + .25
        for n in range(args.messages):
            await asyncio.sleep(max(0, start + n / args.rate - time.monotonic()))
            if args.live_reads and time.monotonic() >= next_read:
                await flush_reads()
                next_read = time.monotonic() + .25
            if args.sample_seconds and time.monotonic() >= next_sample:
                if sample_task is None or sample_task.done():
                    if sample_task is not None:
                        sample_task.result()
                    async def report():
                        nonlocal sample_count, first_sample, last_sample
                        stats = await asyncio.to_thread(sample)
                        last_sample = {k: v for k, v in stats.items() if isinstance(v, (int, float))}
                        if not sample_count:
                            first_sample = last_sample
                        sample_count += 1
                        for metric, value in last_sample.items():
                            peak_sample[metric] = max(peak_sample.get(metric, value), value)
                        print(json.dumps(dict(sample=True, elapsed_s=round(time.monotonic()-start, 2),
                                              submitted=len(sent), accepted=len(accepted), errors=dict(errors),
                                              disconnects=dict(disconnected), **stats)), file=sys.stderr, flush=True)
                    sample_task = asyncio.create_task(report())
                next_sample += args.sample_seconds
            if args.disconnect_idle and n == args.messages // 4:
                storm = asyncio.create_task(disconnect_idle())
            group = args.group > 1 and n % 5 == 0
            i = (n // 5) % args.group if group else (n - n // 5) % min(100, len(clients))
            if args.legacy_senders:
                i = n % min(100, args.group if group else len(clients))
            senders.add(i)
            cid = f"op{n}"
            data = dict(message="x"*256, client_message_id=cid)
            if group:
                data.update(group_id=1, encrypted_keys={f"bench{k}":"key" for k in range(args.group)})
                expected.update((cid,k) for k in range(args.group) if k != i)
            else:
                j = len(clients) - 1 if args.hot_recipient else (i+1) % len(clients)
                data.update(to=f"bench{j}", encrypted_key="key")
                if bindings:
                    data.update(recipient_binding=bindings[j], sender_public_key="fixture", recipient_public_key="fixture")
                expected.add((cid,j))
            sent[cid] = time.monotonic()
            send_lag.append(sent[cid] - (start + n / args.rate))
            event = "send_group_message" if group else ("send_bound_message" if bindings else "send_message")
            await clients[i].emit(event, data)
        submission_seconds = round(time.monotonic() - start, 3)
        if sample_task:
            await sample_task
        if storm:
            await storm
        deadline = time.monotonic()+10
        while (len(accepted)<len(sent) or expected-delivered.keys()) and time.monotonic()<deadline:
            await asyncio.sleep(.02)
        expected_hints = {(accepted[cid][1], i, 1) for cid, i in expected
                          if args.external_worker and args.group > 1 and int(cid[2:]) % 5 == 0 and cid in accepted}
        while expected_hints - group_hints.keys() and time.monotonic() < deadline:
            await asyncio.sleep(.02)
        receipt_ms = None
        if args.live_reads:
            await flush_reads()
            deadline = time.monotonic() + 15
            while (not requested.issubset(confirmed) or pending_reads) and time.monotonic() < deadline:
                if pending_reads or (retry_reads and retry_reads[0][0] <= time.monotonic()):
                    await flush_reads()
                await asyncio.sleep(.05)
        if args.receipts:
            # Synthetic receipt phase after delivery. This measures the protocol
            # and SQL state, not actual device persistence or UI visibility.
            began = time.monotonic()
            batches = defaultdict(list)
            for cid, i in sorted(expected):
                if cid in accepted and (cid, i) in delivered:
                    batches[i].append(accepted[cid][1])
            for read in (False, True):
                for i, mids in batches.items():
                    for offset in range(0, len(mids), 50):
                        chunk = mids[offset:offset+50]
                        requested.update((i, mid, read) for mid in chunk)
                        await clients[i].emit("receipts_v2", dict(read=read, message_ids=chunk, sync_v2=True))
                deadline = time.monotonic()+10
                while requested-confirmed and time.monotonic() < deadline:
                    await asyncio.sleep(.02)
            receipt_ms = round((time.monotonic() - began)*1000, 2)
        # Include the asynchronous summary refreshes queued by changed receipts.
        drain_start = time.monotonic()
        if args.live_reads or args.receipts:
            while time.monotonic() - drain_start < 15:
                if not (await asyncio.to_thread(sample))["pending"]:
                    break
                await asyncio.sleep(.1)
        drain_ms = round((time.monotonic()-drain_start)*1000, 2)
        upload_results = await upload_task if upload_task else []
        after = metrics()
        if before["pids"] != after["pids"]:
            raise RuntimeError("Gateway restarted during measurement")
        end = cache.info()
        def p95(values):
            return round(sorted(values)[math.ceil(len(values)*.95)-1]*1000, 2) if values else None
        with psycopg2.connect(os.environ["DATABASE_URL"]) as conn, conn.cursor() as cur:
            cur.execute("select client_message_id,message_id from private_messages union all select client_message_id,message_id from group_messages")
            rows = cur.fetchall()
            cur.execute("""
                SELECT client_message_id, recipient_username, message_id FROM private_messages
                UNION ALL
                SELECT g.client_message_id, r.recipient_username, g.message_id
                FROM group_message_recipients r JOIN group_messages g USING (message_id)
            """)
            recipient_rows = cur.fetchall()
            missing_receipt_state = 0
            if args.receipts or args.live_reads:
                cur.execute("""SELECT count(*) FROM (
                    SELECT delivered_at, seen_at FROM private_messages UNION ALL
                    SELECT delivered_at, seen_at FROM group_message_recipients
                    ) r WHERE delivered_at IS NULL OR seen_at IS NULL OR seen_at < delivered_at""")
                missing_receipt_state = cur.fetchone()[0]
            actual = set(recipient_rows)
            required = {(cid, f"bench{i}", accepted[cid][1]) for cid, i in expected if cid in accepted}
            wire = {(cid, f"bench{i}", mid) for cid, i, mid in wire_ids}
            cur.execute("select count(*) from group_message_recipients")
            recipients = cur.fetchone()[0]
            uploads = None
            if args.uploads:
                cur.execute("SELECT count(*) FROM media_submission_receipts WHERE response_status=201")
                uploads = dict(requested=args.uploads, receipt_rows=cur.fetchone()[0], writes=after["upload_writes"],
                               bytes=after["upload_bytes"], replayed=len(upload_results),
                               busy=sum(b for b, _ in upload_results), pair_p95_ms=p95([t for _, t in upload_results]))
                if (uploads["writes"] != args.uploads or uploads["receipt_rows"] != args.uploads or
                        uploads["bytes"] != args.uploads * (args.upload_mib * 2**20 + 44)):
                    raise RuntimeError("Upload receipt or storage reconciliation failed")
            cur.execute("""SELECT count(*), coalesce(max(attempts),0) FROM message_dispatch
                           WHERE completed_at IS NULL""")
            pending, max_attempts = cur.fetchone()
        worker_phases = None
        if args.worker_phases:
            worker_phases = []
            for worker in workers:
                path = Path(os.environ["BENCH_FILE"]).parent / f"worker-{worker.pid}.json"
                for _ in range(100):
                    if path.exists():
                        break
                    await asyncio.sleep(.01)
                sample = json.loads(path.read_text())
                worker_phases.append({name: {metric: round(value, 2) for metric, value in row.items()}
                                      for name, row in sample.items()})
        workload_disconnects = dict(disconnected)
        if args.routing_probe:
            await probe_routing(clients)
        print(json.dumps(dict(gateways=len(urls), routing_probe=args.routing_probe, users=len(clients), rate=args.rate, group=args.group, mode=after["mode"],
            server="gunicorn" if args.gunicorn else "werkzeug", legacy_senders=args.legacy_senders, active_senders=len(senders),
            workers=args.workers if args.external_worker else 0, live_reads=args.live_reads, read_batches=read_batches, hot_recipient=args.hot_recipient,
            bound=args.bound, drain_ms=drain_ms, reconnect_ms=reconnect_ms, receipt_ms=receipt_ms, requested_receipts=len(requested),
            missing_receipts=len(requested-confirmed), unexpected_receipts=len(confirmed-requested),
            worker_phases=worker_phases, uploads=uploads, retry_reads=args.retry_reads, replayed_reads=replayed_reads, ignored_confirmations=ignored_confirmations,
            expected_group_hints=len(expected_hints), missing_group_hints=len(expected_hints-group_hints.keys()),
            unexpected_group_hints=len(group_hints.keys()-expected_hints) if args.external_worker else None,
            duplicate_group_hints=sum(group_hints.values())-len(group_hints),
            invalid_receipt_rows=missing_receipt_state,
            unacked=len(sent.keys()-accepted.keys()), missing_canonical=len(sent.keys()-{c for c,_ in rows}),
            duplicate_canonical=len(rows)-len({c for c,_ in rows}),
            missing_recipient_rows=len(required-actual), unexpected_recipient_rows=len(actual-required),
            duplicate_recipient_rows=len(recipient_rows)-len(actual),
            missing_wire_ids=len(required-wire), unexpected_wire_ids=len(wire-required),
            pending_dispatch=pending, max_pending_attempts=max_attempts,
            submitted=len(sent), accepted=len(accepted), canonical=len(rows), group_rows=recipients,
            submission_seconds=submission_seconds,
            samples=dict(count=sample_count, period_s=args.sample_seconds, first=first_sample,
                         last=last_sample, peak=peak_sample) if args.sample_seconds else None,
            lost=len({(c,m) for c,(_,m) in accepted.items()}-set(rows)), missing=len(expected-delivered.keys()),
            duplicate_events=duplicates, ack_p95_ms=p95([t-sent[c] for c,(t,_) in accepted.items()]),
            delivery_p95_ms=p95([delivered[k]-sent[k[0]] for k in expected & delivered.keys()]),
            sql=after["sql"][0]-before["sql"][0], sql_seconds=round(after["sql"][1]-before["sql"][1],3),
            errors=dict(errors), send_lag_p95_ms=p95(send_lag), send_lag_max_ms=round(max(send_lag)*1000, 2),
            disconnects=workload_disconnects, planned_disconnects=args.disconnect_idle, pool_holds=after["holds"],
            slow_sql=after["slow_sql"], pool_peak=after["sql"][2], redis=end["total_commands_processed"]-info["total_commands_processed"],
            misses=end["keyspace_misses"]-info["keyspace_misses"], rss_mb=sum(proc.memory_info().rss for proc in procs)//2**20,
            worker_cpu_seconds=round(sum(sum(proc.cpu_times()[:2]) for proc in workers)-worker_cpu, 3),
            worker_rss_mb=sum(proc.memory_info().rss for proc in workers)//2**20,
            cpu_seconds=round(sum(sum(proc.cpu_times()[:2]) for proc in procs)-cpu,3))))
    finally:
        await asyncio.gather(*(c.disconnect() for c in clients))


def main():
    with ExitStack() as stack:
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        pg = pgserver.get_server(tmp/"data")
        stack.callback(pg.cleanup)
        def launch(*cmd):
            p = subprocess.Popen(cmd)
            stack.callback(p.wait)
            stack.callback(p.terminate)
            return p
        rp = free_port()
        def start_broker():
            return launch("redis-server", "--bind", "127.0.0.1", "--port", str(rp), "--dir", str(tmp),
                          "--save", "", "--logfile", str(tmp/"redis.log"))
        broker = start_broker()
        cache = redis.Redis(port=rp)
        port = free_port()
        path = tmp/"tokens"
        os.environ.update(DATABASE_URL=pg.get_uri(), REDIS_HOST="127.0.0.1", REDIS_PORT=str(rp),
            JWT_SECRET_KEY=secrets.token_hex(32), SOCKETIO_MESSAGE_QUEUE="", ASYNC_TASKS_ENABLED="false",
            BENCH_PORT=str(port), BENCH_FILE=str(path), PYTHON_DOTENV_DISABLED="1")
        if args.gunicorn:
            os.environ["MESSAGING_PROCESS"] = "gateway"
        if args.external_worker:
            os.environ.update(SOCKETIO_MESSAGE_QUEUE=f"redis://127.0.0.1:{rp}/0",
                              SOCKETIO_ASYNC_MODE="threading", DURABLE_MESSAGING="true")
        if args.broker_restart or args.live_reads:
            os.environ["MESSAGING_SYNC_V2"] = "true"
        urls = []
        for index in range(args.gateways):
            gateway_port = port if index == 0 else free_port()
            ready = path if index == 0 else tmp / f"ready-{index}"
            os.environ.update(BENCH_PORT=str(gateway_port), BENCH_FILE=str(ready), BENCH_SECONDARY=str(int(index > 0)))
            if args.rollout_probe:
                flag = "true" if index == 0 else "false"
                os.environ.update(DURABLE_MESSAGING=flag, MESSAGING_SYNC_V2=flag)
            p = launch(sys.executable, "-m", "tests.benchmark_messaging", *sys.argv[1:], "--server")
            for _ in range(300):
                if p.poll() is not None:
                    raise RuntimeError("gateway startup failed")
                if ready.exists():
                    time.sleep(.5)
                    break
                time.sleep(.1)
            else:
                raise RuntimeError("gateway startup timed out")
            urls.append(f"http://127.0.0.1:{gateway_port}")
        workers = []
        if args.external_worker and not args.rollout_probe:
            for _ in range(args.workers):
                module = "tests.messaging_worker_probe" if args.worker_phases else "run_message_worker"
                workers.append(psutil.Process(launch(sys.executable, "-m", module).pid))
            time.sleep(2)
        tokens = json.loads(path.read_text())
        if args.nginx:
            from tests.messaging_proxy_probe import start_proxy, probe
            proxy = start_proxy(args.nginx, tmp, urls, free_port(), launch)
            asyncio.run(probe(proxy, urls, tokens, p, ready.with_suffix(".committed")))
        elif args.rollout_probe:
            from tests.messaging_rollout_probe import probe
            binding = json.loads(path.with_suffix(".peers").read_text())[1]
            asyncio.run(probe(urls, tokens[0], binding, lambda: launch(sys.executable, "-m", "run_message_worker")))
        elif args.broker_restart:
            asyncio.run(broker_recovery(urls, tokens, cache, start_broker, broker))
        else:
            bindings = json.loads(path.with_suffix(".peers").read_text()) if args.bound else None
            asyncio.run(load(urls, tokens, cache, bindings, workers))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for name, default in dict(users=10, messages=50, rate=20, group=0).items():
        parser.add_argument("--"+name, type=int, default=default)
    parser.add_argument("--sample-seconds", type=int, default=0, help="Emit isolated PostgreSQL, Redis and pool samples to stderr")
    parser.add_argument("--receipts", action="store_true")
    parser.add_argument("--bound", action="store_true", help="Send private traffic with fixture peer bindings")
    parser.add_argument("--live-reads", action="store_true", help="Batch simulated reads during traffic every 250 ms")
    parser.add_argument("--uploads", type=int, default=0, choices=range(17), help="Concurrent private/group HTTP uploads and replays")
    parser.add_argument("--upload-mib", type=int, default=1, choices=range(1, 9))
    parser.add_argument("--retry-reads", action="store_true", help="Retry unconfirmed live reads after five seconds")
    parser.add_argument("--lose-first-read-ack", action="store_true", help="Simulate one lost live read confirmation")
    parser.add_argument("--hot-recipient", action="store_true", help="Send all private traffic to the last idle client")
    parser.add_argument("--nginx", help="Path to nginx for a dedicated affinity and gateway-loss test")
    parser.add_argument("--rollout-probe", action="store_true", help="Dedicated mixed gateway rollback test")
    parser.add_argument("--broker-restart", action="store_true", help="Dedicated two-gateway Redis outage test")
    parser.add_argument("--reconnect", action="store_true")
    parser.add_argument("--worker-phases", action="store_true", help="Collect inclusive timings per dispatch function")
    parser.add_argument("--workers", type=int, default=1, choices=range(1, 5))
    parser.add_argument("--gateways", type=int, default=1, choices=range(1, 5))
    parser.add_argument("--routing-probe", action="store_true")
    parser.add_argument("--disconnect-idle", type=int, default=0)
    parser.add_argument("--gunicorn", action="store_true")
    parser.add_argument("--legacy-senders", action="store_true")
    parser.add_argument("--external-worker", action="store_true")
    parser.add_argument("--server", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if (args.worker_phases or args.workers > 1) and (not args.external_worker or args.nginx or args.broker_restart):
        parser.error("Multiple workers require the external worker traffic harness")
    if args.hot_recipient and (args.users <= 100 or args.disconnect_idle or args.group >= args.users):
        parser.error("Use an idle recipient outside the first 100 senders and the group")
    if args.uploads and (not args.external_worker or args.nginx or args.broker_restart or args.group < 2):
        parser.error("Use a group and an external worker for HTTP uploads without fault probes")
    if args.lose_first_read_ack and not args.retry_reads:
        parser.error("Lost read confirmation simulation requires --retry-reads")
    if args.retry_reads and not args.live_reads:
        parser.error("--retry-reads requires --live-reads")
    if args.live_reads and args.receipts:
        parser.error("Select live or post-run receipts separately")
    if (args.live_reads or args.bound or args.hot_recipient) and (not args.external_worker or args.nginx or args.broker_restart):
        parser.error("Traffic options require an external worker and no fault probe")
    if args.nginx and args.broker_restart:
        parser.error("Run proxy and Redis fault probes separately")
    if args.rollout_probe and (args.broker_restart or args.nginx or args.bound or args.live_reads or
                               args.hot_recipient or args.uploads or args.worker_phases or args.workers != 1):
        parser.error("Run the mixed rollout probe separately")
    if (args.broker_restart or args.nginx or args.rollout_probe) and (not args.gunicorn or args.gateways != 2 or args.routing_probe or
                                args.disconnect_idle or args.receipts or args.reconnect):
        parser.error("Fault probes require two Gunicorn gateways without other probes")
    if args.receipts and not args.external_worker:
        parser.error("--receipts requires --external-worker")
    if args.gateways > 1 and (not args.gunicorn or args.users < args.gateways):
        parser.error("Multiple gateways require Gunicorn and at least one client per gateway")
    if args.gunicorn and not args.external_worker:
        parser.error("--gunicorn requires --external-worker")
    assert 2 <= args.users and 0 <= args.group <= args.users
    if args.messages < 1 or args.rate < 1 or args.sample_seconds < 0:
        parser.error("Use positive messages and rate and a nonnegative sampling interval")
    if args.routing_probe and (not args.external_worker or args.group < 2 or args.disconnect_idle):
        parser.error("--routing-probe requires --external-worker, a group and no idle disconnects")
    if args.disconnect_idle and not 0 < args.disconnect_idle <= args.users - max(101, args.group):
        parser.error("disconnect only idle clients outside sender and recipient ranges")
    server() if args.server else main()
