"""Opt-in maintenance process. Use a direct PostgreSQL session for leadership."""
import time

from run_message_worker import worker_app
from app import (_start_daily_winner_worker, _start_moderation_cleanup_worker,
                 _start_story_cleanup_worker)
from app.db import db
from app.services.public_room_message_expiry_service import expire_due_batch


def acquire_leadership(connection):
    """Leadership ends when this dedicated PostgreSQL session closes."""
    return connection.exec_driver_sql("SELECT pg_try_advisory_lock(41608, 1)").scalar_one()


def main():
    app = worker_app()
    if not app.config["MESSAGING_EXTERNAL_SCHEDULER"]:
        raise SystemExit("Set MESSAGING_EXTERNAL_SCHEDULER on the scheduler and gateways")
    with app.app_context():
        engine = db.engine
    # Keep the leadership session out of the pool on exit. Connection loss
    # terminates this process so a supervisor can restart and reacquire.
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as leader:
        try:
            if not acquire_leadership(leader):
                raise SystemExit("Another messaging scheduler is active")
            _start_moderation_cleanup_worker(app)
            _start_daily_winner_worker(app)
            _start_story_cleanup_worker(app)
            while True:
                leader.exec_driver_sql("SELECT 1").scalar_one()
                try:
                    with app.app_context():
                        count = expire_due_batch()
                    time.sleep(.05 if count >= 100 else 1)
                except Exception as error:
                    app.logger.error("expiry_sweep_failed class=%s", type(error).__name__)
                    time.sleep(2)
        finally:
            leader.invalidate()


if __name__ == "__main__":
    main()
