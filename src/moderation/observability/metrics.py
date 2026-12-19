from collections.abc import Iterator
from time import process_time

from prometheus_client import REGISTRY, Counter, Gauge, Histogram
from prometheus_client.core import CounterMetricFamily
from prometheus_client.registry import Collector

# Кэш отвечает за миллисекунды, промах при нагрузочном профиле модели занимает 50-300 мс.
# По умолчанию модель думает до 6 секунд, таймаут модели 3 секунды. Поэтому бакеты частые
# до 0.5 секунды под порог SLO, реже до 10 секунд для медленных ответов и таймаутов и два
# последних для очереди при перегрузке, где клиент k6 ждёт до 60 секунд
HTTP_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 2, 3, 4, 6, 10, 30, 60)
MODEL_BUCKETS = (0.05, 0.1, 0.2, 0.3, 0.5, 1, 2, 3, 4, 5, 6)

HTTP_REQUESTS = Counter("http_requests_total", "HTTP запросы", ["method", "path", "status"])
HTTP_DURATION = Histogram(
    "http_request_duration_seconds",
    "Время обработки HTTP запроса",
    ["method", "path"],
    buckets=HTTP_BUCKETS,
)
HTTP_IN_FLIGHT = Gauge("http_in_flight_requests", "Запросы в обработке")

MODEL_PREDICTIONS = Counter("model_predictions_total", "Вызовы модели", ["result"])
MODEL_DURATION = Histogram(
    "model_prediction_duration_seconds", "Время работы модели", buckets=MODEL_BUCKETS
)
MODEL_IN_FLIGHT = Gauge("model_in_flight", "Одновременные вызовы модели")
MODEL_REJECTED = Counter("model_rejected_total", "Запросы без свободного места для модели")
CACHE_REQUESTS = Counter("cache_requests_total", "Обращения к кэшу", ["result"])

DB_POOL_CONNECTIONS = Gauge("db_pool_connections", "Соединения пула PostgreSQL", ["state"])
DB_POOL_ACQUIRE = Histogram(
    "db_pool_acquire_seconds",
    "Ожидание соединения из пула",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)

WORKER_MESSAGES = Counter("moderation_messages_total", "Обработанные сообщения", ["status"])
WORKER_RETRIES = Counter("moderation_retries_total", "Повторы после временной ошибки")
WORKER_DLQ = Counter("moderation_dlq_total", "Сообщения, отправленные в DLQ")
TASK_E2E = Histogram(
    "moderation_task_e2e_seconds",
    "Время от создания задачи до сохранения результата",
    buckets=(0.5, 1, 2, 3, 5, 10, 20, 30, 60, 120, 300, 600),
)

OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Неотправленные строки outbox")
OUTBOX_OLDEST_AGE = Gauge(
    "outbox_oldest_unpublished_age_seconds", "Возраст самой старой неотправленной строки"
)
OUTBOX_PUBLISHED = Counter("outbox_published_total", "Опубликованные события outbox")


class CpuCollector(Collector):
    def collect(self) -> Iterator[CounterMetricFamily]:
        yield CounterMetricFamily(
            "moderation_process_cpu_seconds", "Процессорное время процесса", value=process_time()
        )


REGISTRY.register(CpuCollector())
