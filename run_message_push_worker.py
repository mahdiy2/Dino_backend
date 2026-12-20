"""Run independently of socket delivery. Keep running to drain queued pushes on rollback."""
import time

from run_message_worker import worker_app
from app.services import message_push


def main():
    app = worker_app()
    while True:
        try:
            with app.app_context():
                job = message_push.claim()
                if job:
                    message_push.process(*job)
            if not job:
                time.sleep(.5)
        except Exception as error:
            app.logger.error("message_push_worker_error class=%s", type(error).__name__)
            time.sleep(2)


if __name__ == "__main__":
    main()
