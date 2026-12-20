"""Loopback Nginx affinity and lost-ACK probe for benchmark_messaging."""
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit

import aiohttp
import psycopg2
import socketio


def pause_after_commit():
    """Only installed in the disposable secondary Gunicorn worker."""
    from app.services import message_service

    original = message_service.send_message_with_status

    def submit(*args, **kwargs):
        payload, created = original(*args, **kwargs)
        if created and kwargs.get("client_message_id") == "before-failover":
            Path(os.environ["BENCH_FILE"]).with_suffix(".committed").touch()
            # The harness terminates this gateway before the handler can ACK.
            time.sleep(30)
            raise RuntimeError("Test gateway did not terminate")
        return payload, created

    message_service.send_message_with_status = submit


def start_proxy(binary, tmp, urls, port, launch):
    upstream = "\n".join(f"server 127.0.0.1:{urlsplit(url).port} max_fails=1 fail_timeout=30s;" for url in urls)
    conf = tmp / "nginx.conf"
    conf.write_text(f"""
daemon off;
worker_processes 1;
pid {tmp}/proxy.pid;
error_log {tmp}/proxy.log warn;
events {{ worker_connections 128; }}
http {{
    access_log off;
    client_body_temp_path {tmp}/body;
    proxy_temp_path {tmp}/proxy;
    fastcgi_temp_path {tmp}/fastcgi;
    uwsgi_temp_path {tmp}/uwsgi;
    scgi_temp_path {tmp}/scgi;
    map $http_upgrade $connection_upgrade {{ default upgrade; '' close; }}
    upstream gateways {{
        hash $remote_addr consistent;
        {upstream}
    }}
    server {{
        listen 127.0.0.1:{port};
        location / {{
            proxy_pass http://gateways;
            proxy_http_version 1.1;
            proxy_set_header Host $http_host;
            proxy_set_header Upgrade $http_upgrade;
            proxy_set_header Connection $connection_upgrade;
            proxy_buffering off;
            proxy_read_timeout 75s;
            proxy_next_upstream error timeout;
        }}
    }}
}}
""")
    process = launch(binary, "-p", str(tmp), "-e", "stderr", "-c", str(conf))
    for _ in range(100):
        if process.poll() is not None:
            raise RuntimeError("Nginx failed to start")
        if (tmp / "proxy.pid").exists():
            return f"http://127.0.0.1:{port}"
        time.sleep(.05)
    raise RuntimeError("Nginx startup timeout")


async def probe(proxy, urls, tokens, secondary, marker):
    async def pid(http, url):
        async with http.get(url + "/bench") as response:
            response.raise_for_status()
            return (await response.json())["pid"]

    def bound(ip):
        return aiohttp.ClientSession(connector=aiohttp.TCPConnector(local_addr=(ip, 0), force_close=True))

    async with aiohttp.ClientSession() as http:
        workers = [await pid(http, url) for url in urls]
    sources = {}
    for i in range(2, 65):
        source = f"127.0.0.{i}"
        async with bound(source) as http:
            worker = await pid(http, proxy)
            assert worker in workers and await pid(http, proxy) == worker
            sources[worker] = source
        if len(sources) == 2:
            break
    assert len(sources) == 2

    async with bound(sources[workers[1]]) as sending, bound(sources[workers[0]]) as receiving:
        sender = socketio.AsyncClient(http_session=sending, reconnection=False)
        recipient = socketio.AsyncClient(http_session=receiving, reconnection=False)
        acks, arrivals = asyncio.Queue(), asyncio.Queue()
        sender.on("message_sent", acks.put_nowait)
        recipient.on("new_message", arrivals.put_nowait)
        body = dict(to="bench1", message="cipher", encrypted_key="wrapped", client_message_id="before-failover")
        try:
            for i, client in enumerate((sender, recipient)):
                await client.connect(proxy, auth={"token": tokens[i]}, transports=["websocket"], wait_timeout=10)
            await sender.emit("send_message", body)
            for _ in range(200):
                if marker.exists():
                    break
                await asyncio.sleep(.05)
            assert marker.exists() and acks.empty()
            secondary.terminate()
            await asyncio.to_thread(secondary.wait, 12)
            for _ in range(100):
                if not sender.connected:
                    break
                await asyncio.sleep(.05)
            assert not sender.connected and recipient.connected and acks.empty()
            assert await pid(sending, proxy) == workers[0]
            await sender.connect(proxy, auth={"token": tokens[0]}, transports=["websocket"], wait_timeout=10)
            seen = set()
            for cid in ("before-failover", "after-failover"):
                await sender.emit("send_message", dict(body, client_message_id=cid))
                ack = await asyncio.wait_for(acks.get(), 10)
                incoming = await asyncio.wait_for(arrivals.get(), 10)
                assert ack["client_message_id"] == incoming["client_message_id"] == cid
                assert ack["message_id"] == incoming["message_id"]
                seen.add(ack["message_id"])
            assert len(seen) == 2
            with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as conn, conn.cursor() as cur:
                conn.autocommit = True
                for _ in range(100):
                    cur.execute("""SELECT p.message_id, d.completed_at IS NOT NULL FROM private_messages p
                                   LEFT JOIN message_dispatch d USING(message_id)""")
                    rows = cur.fetchall()
                    if len(rows) == 2 and all(done for _, done in rows):
                        break
                    await asyncio.sleep(.05)
                assert len(rows) == 2 and {mid for mid, done in rows if done} == seen
                assert arrivals.empty() and acks.empty()
            print(json.dumps(dict(proxy="nginx", affinity="source_address", gateways=2,
                                  lost_ack_recovered=True, failover=True, canonical=2,
                                  recipient_events=2, pending=0)), flush=True)
        finally:
            await asyncio.gather(sender.disconnect(), recipient.disconnect())
