import os

import pytest

from ..backfill import gtfs_cache


def test_backfills_use_the_shared_cache(monkeypatch, tmp_path):
    monkeypatch.delenv("LOCAL_ARCHIVE_PATH", raising=False)
    monkeypatch.setenv("GTFS_DATA_DIR", str(tmp_path / "transitmatters-gtfs"))

    path = gtfs_cache.local_archive_path()

    assert path == os.path.join(tmp_path, "transitmatters-gtfs", "sqlite_feeds")
    assert os.path.isdir(path)


def test_an_explicit_archive_path_wins(monkeypatch):
    monkeypatch.setenv("LOCAL_ARCHIVE_PATH", "/feeds/elsewhere")

    assert gtfs_cache.local_archive_path() == "/feeds/elsewhere"


def test_backfills_refuse_to_run_without_the_shared_cache(monkeypatch):
    monkeypatch.delenv("LOCAL_ARCHIVE_PATH", raising=False)
    monkeypatch.delenv("GTFS_DATA_DIR", raising=False)

    with pytest.raises(SystemExit, match="GTFS_DATA_DIR"):
        gtfs_cache.local_archive_path()
