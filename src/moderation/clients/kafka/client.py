from collections.abc import Sequence

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from moderation.observability.tracing import KAFKA_HEADER
from moderation.settings import Settings


def create_producer(settings: Settings) -> AIOKafkaProducer:
    return AIOKafkaProducer(bootstrap_servers=settings.kafka_brokers, acks="all")


def create_consumer(settings: Settings) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_brokers,
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


def trace_headers(trace_id: str | None) -> list[tuple[str, bytes]]:
    return [] if trace_id is None else [(KAFKA_HEADER, trace_id.encode())]


def trace_from_headers(headers: Sequence[tuple[str, bytes]] | None) -> str | None:
    for key, value in headers or ():
        if key == KAFKA_HEADER:
            return value.decode("latin-1")
    return None
