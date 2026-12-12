import fcntl
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from jobs.moderation_monitor import main


def test_database_unavailable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    with patch("jobs.moderation_monitor.metrics", side_effect=ConnectionRefusedError("offline")):
        main()
    record = json.loads(Path("logs/moderation_monitor.log").read_text())
    assert record["ok"] is False
    assert record["error"] == "offline"


def test_overlapping_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    Path("logs").mkdir()
    with Path("logs/moderation_monitor.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with patch("jobs.moderation_monitor.metrics") as metrics:
            main()
        metrics.assert_not_called()
    assert not Path("logs/moderation_monitor.log").exists()
