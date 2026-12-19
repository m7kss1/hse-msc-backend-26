import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from uuid import uuid4

HTTP_HEADER = "X-Trace-Id"
KAFKA_HEADER = "trace_id"

_VALID = re.compile(r"[A-Za-z0-9-]{8,64}")
_trace_id: ContextVar[str | None] = ContextVar("trace_id", default=None)


def new_trace_id() -> str:
    return uuid4().hex


def get_trace_id() -> str | None:
    return _trace_id.get()


def normalize(value: str | None) -> str:
    return value if value is not None and _VALID.fullmatch(value) else new_trace_id()


@contextmanager
def trace_context(trace_id: str | None = None) -> Iterator[str]:
    value = normalize(trace_id)
    token = _trace_id.set(value)
    try:
        yield value
    finally:
        _trace_id.reset(token)
