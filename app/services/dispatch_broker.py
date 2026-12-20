"""Write-only Socket.IO publisher for SQL dispatch workers."""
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

    def _publish(self, data):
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
