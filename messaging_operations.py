"""Local operator command. Default to read-only aggregate queue status."""
import argparse
import json
import os
import re
import sys
import time

from flask import Flask


def legacy_depths(client):
    """Atomic read of all legacy task queues. Never sample payloads or treat outages as zero."""
    from app.services import async_task_service as tasks
    with client.pipeline(transaction=True) as pipe:
        pipe.llen(tasks._queue_name())
        pipe.zcard(tasks._retry_queue_name())
        pipe.llen(tasks._failed_queue_name())
        pipe.zcard(tasks._inflight_name())
        ready, delayed, failed, inflight = pipe.execute()
    return dict(legacy_ready=ready, legacy_delayed=delayed, legacy_failed=failed, legacy_inflight=inflight)


# Inspect only the first score of each sorted set inside Redis. Envelope
# contents never cross the monitoring connection, even for malformed jobs.
_LEGACY_AGES = """
local now = tonumber(redis.call('TIME')[1])
local function age(key)
    local pair = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    if #pair == 0 then return 0 end
    return math.max(0, now - math.floor(tonumber(pair[2])))
end
return {age(KEYS[1]), age(KEYS[2])}
"""


def legacy_health(client):
    from app.services import async_task_service as tasks
    status = legacy_depths(client)
    held, overdue = client.eval(_LEGACY_AGES, 2, tasks._inflight_name(), tasks._retry_queue_name())
    return dict(status, legacy_oldest_claim_seconds=held, legacy_retry_overdue_seconds=overdue)


# Index is just a bounded lookup hint from the restricted snapshot. If ranks
# shifted, never substitute the claim now at that index. Return no envelope.
_CONFIRM_CLAIM = """
local pair = redis.call('ZRANGE', KEYS[1], ARGV[1], ARGV[1], 'WITHSCORES')
if #pair ~= 2 or tonumber(pair[2]) ~= tonumber(ARGV[2]) then return 0 end
if string.sub(pair[1], 1, 32) ~= ARGV[3] then return 0 end
local valid, task = pcall(cjson.decode, string.sub(pair[1], 33))
if not valid or type(task) ~= 'table' or task.task_id ~= ARGV[4] then return 0 end
if ARGV[5] == 'verify' then return 1 end
if ARGV[5] ~= 'completed' then return 0 end
return redis.call('ZREM', KEYS[1], pair[1])
"""


def reconcile_claim(client, evidence, *, completed=False):
    """Match one independently reconciled snapshot entry. Never enqueue work."""
    from app.services import async_task_service as tasks
    queue = tasks._inflight_name()
    if not isinstance(evidence, dict) or evidence.get("queue") != queue:
        return False
    rank, claimed = evidence.get("rank"), evidence.get("claimed_at")
    claim, task = evidence.get("claim_id"), evidence.get("task_id")
    if (type(rank) is not int or rank < 0 or type(claimed) is not int or claimed <= 0
            or not isinstance(claim, str) or not re.fullmatch("[0-9a-f]{32}", claim)
            or not isinstance(task, str) or not task.strip() or len(task) > 128):
        return False
    if completed and (evidence.get("effect_confirmed") is not True or evidence.get("quiesced") is not True):
        return False
    return bool(client.eval(_CONFIRM_CLAIM, 1, queue, rank, claimed, claim, task,
                            "completed" if completed else "verify"))


def configure_queues(app, environ):
    # This minimal CLI app does not load the server config or dotenv.
    for name in ("ASYNC_TASK_QUEUE_NAME", "ASYNC_TASK_RETRY_QUEUE_NAME", "ASYNC_TASK_FAILED_QUEUE_NAME"):
        if name in environ:
            app.config[name] = environ[name]


def drain_pending(status):
    return any(status[k] for k in ("pending", "provider_pending", "legacy_ready",
                                   "legacy_delayed", "legacy_failed", "legacy_inflight"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--verify-held", action="store_true", help="Read one claim reference from standard input")
    actions.add_argument("--settle-confirmed", action="store_true",
                         help="Acknowledge one independently verified completed effect from standard input")
    actions.add_argument("--check-drain", action="store_true",
                         help="Check all legacy queue depths and pending SQL work after quiescing writers")
    actions.add_argument("--prune-push-days", type=int, metavar="DAYS",
                         help="Remove up to 500 expired, completed provider jobs older than DAYS")
    actions.add_argument("--retry-failed", type=int, metavar="JOB_ID")
    parser.add_argument("--push", action="store_true", help="Include the optional SQL provider queue")
    parser.add_argument("--legacy", action="store_true", help="Include Redis queue depths and oldest claim and overdue ages")
    parser.add_argument("--postgres", action="store_true", help="Include PostgreSQL pressure and sync backlog")
    parser.add_argument("--prometheus", action="store_true", help="Print aggregate gauges in exposition format")
    parser.add_argument("--max-age", type=int, default=300, help="Exit 2 if oldest job exceeds this many seconds")
    args = parser.parse_args()
    if args.prune_push_days is not None and not 1 <= args.prune_push_days <= 36500:
        parser.error("Choose a retention window of 1 to 36500 days")
    reconcile = args.verify_held or args.settle_confirmed
    if (args.check_drain or args.legacy or reconcile) and not os.environ.get("REDIS_HOST", "").strip():
        parser.error("Provide an explicit REDIS_HOST for legacy inspection")
    if not os.environ.get("DATABASE_URL"):
        parser.error("Provide an explicit DATABASE_URL")
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    os.environ["SOCKETIO_ASYNC_MODE"] = "threading"
    from app.db import db
    from app.services.durable_messaging import dispatch_health, retry_failed
    app = Flask(__name__)
    app.config["SQLALCHEMY_DATABASE_URI"] = os.environ["DATABASE_URL"]
    configure_queues(app, os.environ)
    db.init_app(app)
    with app.app_context():
        if args.retry_failed is not None and not retry_failed(args.retry_failed):
            parser.error("Job not found, active, completed or not failed")
        status = dispatch_health()
        if args.prune_push_days is not None:
            from app.services.message_push import prune_completed
            status["provider_pruned"] = prune_completed(args.prune_push_days)
        if args.push or args.check_drain:
            from app.services.message_push import health
            status.update({"provider_" + k: v for k, v in health().items()})
        if args.postgres:
            from sqlalchemy import text
            status.update(db.session.execute(text("""
                SELECT count(*) FILTER (WHERE backend_type='client backend') AS connections,
                       current_setting('max_connections')::integer AS connection_limit,
                       count(*) FILTER (WHERE datname=current_database() AND wait_event_type='Lock') AS lock_waiters,
                       count(*) FILTER (WHERE datname=current_database() AND state='idle in transaction') AS idle_transactions,
                       (SELECT count(*) FROM (SELECT 1 FROM messaging_changes
                           WHERE position IS NULL LIMIT 10001) backlog) AS sync_dirty_capped
                FROM pg_stat_activity
            """)).mappings().one())
        if args.check_drain or args.legacy or reconcile:
            db.session.remove()
            import redis
            from app.extensions.redis_client import redis_client
            try:
                options = dict(redis_client.connection_pool.connection_kwargs)
                options.update(socket_timeout=3, socket_connect_timeout=3)
                with redis.Redis(**options) as client:
                    if reconcile:
                        raw = sys.stdin.buffer.read(4097)
                        if len(raw) > 4096 or not reconcile_claim(client, json.loads(raw),
                                                                  completed=args.settle_confirmed):
                            parser.exit(2, "Claim evidence incomplete or stale. No settlement performed.\n")
                        print(json.dumps({"claim_matched": True, "settled": args.settle_confirmed}))
                        return
                    status.update(legacy_health(client) if args.legacy else legacy_depths(client))
            except Exception as error:
                parser.exit(3, f"Legacy queue operation unavailable or unconfirmed ({type(error).__name__})\n")
        if args.prometheus:
            status["sample_unixtime"] = int(time.time())
            for name, value in sorted(status.items()):
                if value is not None:
                    print(f"# TYPE dino_messaging_{name} gauge")
                    print(f"dino_messaging_{name} {value}")
        else:
            print(json.dumps(status))
        if args.legacy and max(status["legacy_oldest_claim_seconds"], status["legacy_retry_overdue_seconds"]) > args.max_age:
            raise SystemExit(2)
        if args.check_drain and drain_pending(status):
            raise SystemExit(2)
        if status.get("provider_expired") or status.get("provider_expired_leases"):
            raise SystemExit(2)
        if status["oldest_seconds"] > args.max_age or status["expired_leases"]:
            raise SystemExit(2)


if __name__ == "__main__":
    main()
