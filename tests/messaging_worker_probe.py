"""Aggregate timing for the disposable benchmark worker. Never persist arguments."""
import functools
import json
import os
from pathlib import Path
import runpy
import time


def measure():
    os.environ["SOCKETIO_ASYNC_MODE"] = "threading"
    from app.services import durable_messaging as delivery
    path = Path(os.environ["BENCH_FILE"]).parent / f"worker-{os.getpid()}.json"
    temporary = path.with_suffix(".pending")
    totals = {}

    def instrument(name):
        original = getattr(delivery, name)

        @functools.wraps(original)
        def timed(*args, **kwargs):
            start = time.perf_counter()
            try:
                return original(*args, **kwargs)
            finally:
                elapsed = (time.perf_counter() - start) * 1000
                row = totals.setdefault(name, dict(calls=0, total_ms=0., max_ms=0.))
                row["calls"] += 1
                row["total_ms"] += elapsed
                row["max_ms"] = max(row["max_ms"], elapsed)
        setattr(delivery, name, timed)

    for name in ("_claim_jobs", "process", "_private", "_group", "_publish_contact",
                 "_contact_snapshot", "_rooms", "_batch_group_refresh", "_publish_group_refresh"):
        instrument(name)
    drain = delivery.drain

    def sampled_drain():
        count = drain()
        if count:
            temporary.write_text(json.dumps(totals))
            temporary.replace(path)
        return count

    delivery.drain = sampled_drain
    runpy.run_module("run_message_worker", run_name="__main__")


if __name__ == "__main__":
    measure()
