"""Run alongside existing workers with FCM_ENABLED=1."""
import time
from run_message_worker import worker_app
from app.services import fcm

if __name__ == "__main__":
    app = worker_app()
    while fcm.enabled():
        try:
            with app.app_context():
                expanded = fcm.expand()
                if not fcm.process() and not expanded:
                    time.sleep(.5)
        except Exception as error:
            app.logger.error("android_push_worker_error class=%s", type(error).__name__)
            time.sleep(2)
