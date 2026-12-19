from dataclasses import dataclass
from os import getenv

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str = DEFAULT_DATABASE_URL
    db_pool_max_size: int = 10
    db_acquire_timeout_s: float = 0.5
    redis_url: str = "redis://localhost:6379/0"
    redis_prefix: str = "moderation"
    redis_timeout_s: float = 0.2
    # 15 минут покрывают повторные запросы и ограничивают время хранения редко читаемых результатов
    cache_ttl_s: int = 15 * 60
    kafka_brokers: str = "localhost:9092"
    kafka_group_id: str = "moderation-worker"
    request_topic: str = "moderation.requests"
    model_delay_min_s: float = 0.1
    model_delay_max_s: float = 6.0
    model_failure_rate: float = 0.0
    model_timeout_s: float = 3.0
    model_max_concurrency: int = 50
    model_queue_timeout_s: float = 0.1
    model_retry_after_s: int = 1
    log_level: str = "INFO"

    @property
    def dlq_topic(self) -> str:
        return self.request_topic + ".dlq"

    @classmethod
    def from_env(cls) -> "Settings":
        default = cls()
        return cls(
            database_url=getenv("DATABASE_URL", default.database_url),
            db_pool_max_size=int(getenv("DB_POOL_MAX_SIZE", str(default.db_pool_max_size))),
            db_acquire_timeout_s=float(
                getenv("DB_ACQUIRE_TIMEOUT_S", str(default.db_acquire_timeout_s))
            ),
            redis_url=getenv("REDIS_URL", default.redis_url),
            redis_prefix=getenv("REDIS_PREFIX", default.redis_prefix),
            redis_timeout_s=float(getenv("REDIS_TIMEOUT_S", str(default.redis_timeout_s))),
            cache_ttl_s=int(getenv("CACHE_TTL_S", str(default.cache_ttl_s))),
            kafka_brokers=getenv("KAFKA_BROKERS", default.kafka_brokers),
            kafka_group_id=getenv("KAFKA_GROUP_ID", default.kafka_group_id),
            request_topic=getenv("REQUEST_TOPIC", default.request_topic),
            model_delay_min_s=float(getenv("MODEL_DELAY_MIN_S", str(default.model_delay_min_s))),
            model_delay_max_s=float(getenv("MODEL_DELAY_MAX_S", str(default.model_delay_max_s))),
            model_failure_rate=float(getenv("MODEL_FAILURE_RATE", str(default.model_failure_rate))),
            model_timeout_s=float(getenv("MODEL_TIMEOUT_S", str(default.model_timeout_s))),
            model_max_concurrency=int(
                getenv("MODEL_MAX_CONCURRENCY", str(default.model_max_concurrency))
            ),
            model_queue_timeout_s=float(
                getenv("MODEL_QUEUE_TIMEOUT_S", str(default.model_queue_timeout_s))
            ),
            model_retry_after_s=int(
                getenv("MODEL_RETRY_AFTER_S", str(default.model_retry_after_s))
            ),
            log_level=getenv("LOG_LEVEL", default.log_level),
        )
