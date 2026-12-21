"""Mixed-version loopback rehearsal. All services are owned by benchmark_messaging."""
import asyncio
from contextlib import closing
import json
import os

import psycopg2
import socketio


async def probe(urls, token, binding, start_worker):
    with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as conn:
        conn.autocommit = True

        def state():
            with conn.cursor() as cur:
                cur.execute("""SELECT (SELECT count(*) FROM private_messages), count(*),
                               count(*) FILTER (WHERE completed_at IS NULL) FROM message_dispatch""")
                return cur.fetchone()

        async def submit(index, operations):
            client = socketio.AsyncClient(reconnection=False)
            hello, replies = asyncio.Queue(), asyncio.Queue()
            client.on("connected", hello.put_nowait)
            client.on("message_sent", replies.put_nowait)
            client.on("message_error", replies.put_nowait)
            try:
                await client.connect(urls[index], auth={"token": token}, transports=["websocket"], wait_timeout=10)
                flags = await asyncio.wait_for(hello.get(), 10)
                assert flags["bound_private_v1"] is (index == 0)
                assert flags["sync_v2"] is (index == 0)
                result = []
                for body in operations:
                    await client.emit("send_bound_message", body)
                    reply = await asyncio.wait_for(replies.get(), 10)
                    assert reply["client_message_id"] == body["client_message_id"]
                    result.append(reply)
                return result
            finally:
                await client.disconnect()

        # The recipient stays offline. The test observes the first ACK only to
        # compare canonical IDs. No retry uses information from that ACK.
        first = dict(to="bench1", message="fixture", encrypted_key="wrapped", recipient_binding=binding,
                     sender_public_key="fixture", recipient_public_key="fixture", client_message_id="before")
        second = dict(first, client_message_id="during")
        ack, = await submit(0, [first])
        assert state() == (1, 1, 1)
        replay, confirmed, unavailable = await submit(1, [
            first, dict(to="bench1", client_message_id="before", reconcile_only=True), second])
        assert replay["message_id"] == confirmed["message_id"] == ack["message_id"]
        assert unavailable["code"] == "bound_messaging_unavailable"
        assert state() == (1, 1, 1)
        start_worker()
        for _ in range(300):
            if state() == (1, 1, 0):
                break
            await asyncio.sleep(.05)
        else:
            raise RuntimeError("Rollback drain timed out")
        recovered, duplicate = await submit(0, [second, second])
        assert recovered["message_id"] == duplicate["message_id"] != ack["message_id"]
        for _ in range(300):
            if state() == (2, 2, 0):
                break
            await asyncio.sleep(.05)
        else:
            raise RuntimeError("Re-enabled gateway drain timed out")
        with conn.cursor() as cur:
            cur.execute("""SELECT count(*) FROM private_messages WHERE recipient_username='bench1'
                           AND delivered_at IS NULL AND seen_at IS NULL""")
            assert cur.fetchone() == (2,)
        print(json.dumps(dict(mixed_rollout=True, offline_recipient=True, reconciled=True,
                              rollback_drained=True, resumed=True, canonical=2, pending_jobs=0,
                              delivered=0, seen=0)), flush=True)
