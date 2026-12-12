import pytest

from jobs import moderation_worker as worker


@pytest.mark.parametrize(("attempt", "base"), [(0, 1), (1, 2), (4, 16), (5, 30), (10, 30)])
def test_backoff(attempt: int, base: int) -> None:
    assert base <= worker.backoff_delay(attempt) <= base + 0.5
