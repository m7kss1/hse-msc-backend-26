import fcntl
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from moderation.jobs import moderation_monitor, outbox_cleanup


@asynccontextmanager
async def fake_connect(url: str) -> AsyncIterator[MagicMock]:
    db = MagicMock()
    db.transaction.return_value = MagicMock(__aenter__=AsyncMock(), __aexit__=AsyncMock())
    yield db


def test_monitor_writes_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    snapshot = {"pending_count": 1, "pending_age_seconds": 700.0, "outbox_count": 0}
    with (
        patch.object(moderation_monitor, "connect", fake_connect),
        patch.object(moderation_monitor, "MonitoringRepository") as repository,
    ):
        repository.return_value.queue_snapshot = AsyncMock(return_value=snapshot)
        moderation_monitor.main()
    record = json.loads(Path("logs/moderation_monitor.log").read_text())
    assert record["alert"] is True
    assert record["ok"] is True
    assert record["pending_count"] == 1


def test_monitor_database_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    with patch.object(moderation_monitor, "metrics", side_effect=ConnectionRefusedError("offline")):
        moderation_monitor.main()
    record = json.loads(Path("logs/moderation_monitor.log").read_text())
    assert record["ok"] is False
    assert record["error"] == "offline"


def test_monitor_overlapping_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    Path("logs").mkdir()
    with Path("logs/moderation_monitor.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with patch.object(moderation_monitor, "metrics") as metrics:
            moderation_monitor.main()
        metrics.assert_not_called()
    assert not Path("logs/moderation_monitor.log").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("locked", [True, False])
async def test_cleanup(locked: bool) -> None:
    with (
        patch.object(outbox_cleanup, "connect", fake_connect),
        patch.object(outbox_cleanup, "MonitoringRepository") as monitoring,
        patch.object(outbox_cleanup, "OutboxRepository") as outbox,
        patch.object(outbox_cleanup, "ProcessedEventRepository") as events,
    ):
        monitoring.return_value.try_lock = AsyncMock(return_value=locked)
        outbox.return_value.delete_published_before = AsyncMock()
        events.return_value.delete_processed_before = AsyncMock()
        assert await outbox_cleanup.cleanup() is locked
    assert outbox.return_value.delete_published_before.await_count == int(locked)
    if locked:
        outbox.return_value.delete_published_before.assert_awaited_once_with(24)
        events.return_value.delete_processed_before.assert_awaited_once_with(168)
