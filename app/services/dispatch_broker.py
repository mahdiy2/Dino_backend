"""Write-only Socket.IO publisher for SQL dispatch workers."""
from contextlib import contextmanager
from contextvars import ContextVar

from socketio import RedisManager
from redis.backoff import NoBackoff
from redis.retry import Retry


class BrokerPublishFailed(RuntimeError):
    """Publication was not confirmed by Redis. SQL retains the retry."""


class DispatchRedisManager(RedisManager):
    def __init__(self, url):
        super().__init__(url, channel="flask-socketio", write_only=True, redis_options={
            "socket_connect_timeout": 1, "socket_timeout": 1,
            "retry": Retry(NoBackoff(), 0),
        })

        self._batch = ContextVar("dispatch_publications", default=None)

    @contextmanager
    def publication_batch(self):
        """Flush before releasing visibility locks. Never retry a partial publish here."""
        if self._batch.get() is not None:
            raise RuntimeError("Nested publication batch")
        messages = []
        token = self._batch.set(messages)
        try:
            yield
            self._flush(messages)
        finally:
            self._batch.reset(token)

    def _flush(self, messages):
        if not messages:
            return
        try:
            if not self.connected:
                self._redis_connect()
            with self.redis.pipeline(transaction=False) as pipe:
                for message in messages:
                    pipe.publish(self.channel, message)
                replies = pipe.execute()
            if len(replies) != len(messages) or any(type(n) is not int or n <= 0 for n in replies):
                raise BrokerPublishFailed()
        except Exception:
            raise BrokerPublishFailed() from None
        messages.clear()

    def _publish(self, data):
        messages = self._batch.get()
        if messages is not None:
            messages.append(self.json.dumps(data))
            if len(messages) >= 32:
                self._flush(messages)
            return

        # The default manager logs and suppresses final publication errors.
        # Let the leased SQL job own retries, outside the visibility locks.
        try:
            if not self.connected:
                self._redis_connect()
            subscribers = self.redis.publish(self.channel, self.json.dumps(data))
        except Exception:
            raise BrokerPublishFailed() from None
        if not isinstance(subscribers, int) or subscribers <= 0:
            raise BrokerPublishFailed()
        return subscribers
