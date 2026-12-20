"""Standalone delivery worker. Requires the same Socket.IO Redis queue as the gateways."""
import os
import time

os.environ["SOCKETIO_ASYNC_MODE"] = "threading"
from flask import Flask
from app.config import Config
from app.db import db
from app.extensions.extensions import socketio
from app.services.durable_messaging import drain


def worker_app():
    app = Flask(__name__)
    app.config.from_object(Config)
    if not app.config["SOCKETIO_MESSAGE_QUEUE"] or not app.config["DATABASE_URL"]:
        raise SystemExit("Set DATABASE_URL and SOCKETIO_MESSAGE_QUEUE on worker and gateways")
    db.init_app(app)
    # No routes, schema bootstrap, timers or presence loops in a publisher process.
    url = app.config["SOCKETIO_MESSAGE_QUEUE"]
    if url.startswith(("redis://", "rediss://")):
        from app.services.dispatch_broker import DispatchRedisManager
        socketio.init_app(None, client_manager=DispatchRedisManager(url), async_mode="threading")
    else:
        socketio.init_app(None, message_queue=url, async_mode="threading")
    return app


if __name__ == "__main__":
    app = worker_app()
    while True:
        try:
            with app.app_context():
                count = drain()
            if not count:
                time.sleep(.05)
        except Exception as error:
            app.logger.error("worker_loop_error class=%s", type(error).__name__)
            time.sleep(2)
