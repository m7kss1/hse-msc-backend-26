from dataclasses import dataclass
from os import getenv

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    db_pool_max_size: int
    db_acquire_timeout_s: float
    redis_url: str
    redis_timeout_s: float
    model_delay_min_s: float
    model_delay_max_s: float
    model_failure_rate: float
    model_timeout_s: float


def get_settings() -> Settings:
    return Settings(
        database_url=getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        db_pool_max_size=int(getenv("DB_POOL_MAX_SIZE", "10")),
        db_acquire_timeout_s=float(getenv("DB_ACQUIRE_TIMEOUT_S", "0.5")),
        redis_url=getenv("REDIS_URL", "redis://localhost:6379/0"),
        redis_timeout_s=float(getenv("REDIS_TIMEOUT_S", "0.2")),
        model_delay_min_s=float(getenv("MODEL_DELAY_MIN_S", "0.1")),
        model_delay_max_s=float(getenv("MODEL_DELAY_MAX_S", "6")),
        model_failure_rate=float(getenv("MODEL_FAILURE_RATE", "0")),
        model_timeout_s=float(getenv("MODEL_TIMEOUT_S", "3")),
    )
