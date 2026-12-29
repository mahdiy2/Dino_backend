"""Dedicated APNs worker. Use the same database as the gateways."""
import time
from run_message_worker import worker_app
from app.services import fcm

if __name__ == "__main__":
    app = worker_app()
    if not fcm.apple.outbox_enabled() or not fcm.apple._configuration():
        raise SystemExit("Set APNS_OUTBOX_ENABLED=1 and APNS credentials")
    while True:
        try:
            with app.app_context():
                expanded = fcm.expand()
                if not fcm.process(fcm.IosDelivery) and not expanded:
                    time.sleep(.5)
        except Exception as error:
            app.logger.error("ios_push_worker_error class=%s", type(error).__name__)
            time.sleep(2)
