"""One redis.asyncio client per process (works with Valkey and Redis), plus the failure types the adapters catch."""

from pathlib import Path

from redis.asyncio import BlockingConnectionPool, Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

# Anything that means "Valkey is not answering". Limits fail open, caches are skipped, OAuth state and locks fail.
VALKEY_DOWN = (RedisConnectionError, RedisTimeoutError, OSError, TimeoutError)

SCRIPTS = Path(__file__).parent / "scripts"
POOL_SIZE = 32


def make_client(
    url: str, *, socket_timeout: float = 1.0, max_connections: int = POOL_SIZE
) -> Redis:
    """A client over a bounded pool, with short timeouts so a dead Valkey never stalls a request for long."""
    pool = BlockingConnectionPool.from_url(
        url,
        max_connections=max_connections,
        timeout=2.0,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_timeout,
        decode_responses=True,
    )
    return Redis(connection_pool=pool)


def script_text(name: str) -> str:
    return (SCRIPTS / name).read_text(encoding="utf-8")
