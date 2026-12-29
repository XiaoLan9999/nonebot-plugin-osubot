"""Isolated SQLite fixtures. No live plugin, bot or AiriBot database."""

import importlib.util
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

MODULE_PATH = Path(__file__).resolve().parents[1] / "src/nonebot_plugin_osubot/astrbot_migration.py"
spec = importlib.util.spec_from_file_location("astrbot_migration", MODULE_PATH)
migration = importlib.util.module_from_spec(spec)
spec.loader.exec_module(migration)


def test_includes_committed_wal_and_preserves_existing_target(tmp_path):
    source, target = tmp_path / "source #1.db", tmp_path / "osubot.sqlite3"
    with closing(sqlite3.connect(source)) as writer:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE nonebot_plugin_osubot_userdata(id INTEGER)")
        writer.execute("INSERT INTO nonebot_plugin_osubot_userdata VALUES(1)")
        writer.commit()
        assert Path(str(source) + "-wal").stat().st_size > 0
        writer.execute("INSERT INTO nonebot_plugin_osubot_userdata VALUES(2)")
        assert migration.import_database(source, target)
        writer.commit()
        assert not migration.import_database(source, target)
        assert writer.execute("SELECT COUNT(*) FROM nonebot_plugin_osubot_userdata").fetchone() == (2,)

    with closing(sqlite3.connect(target)) as db:
        assert db.execute("SELECT id FROM nonebot_plugin_osubot_userdata").fetchall() == [(1,)]
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_invalid_source_is_not_published_and_retry_works(tmp_path):
    source, target = tmp_path / "source.db", tmp_path / "osubot.sqlite3"
    assert not migration.import_database(source, target)
    with closing(sqlite3.connect(source)) as db:
        db.execute("CREATE TABLE unrelated(id INTEGER)")
        with pytest.raises(sqlite3.DatabaseError, match="no OSUBot tables"):
            migration.import_database(source, target)
        assert not target.exists()
        db.execute("CREATE TABLE nonebot_plugin_osubot_userdata(id INTEGER)")
    assert migration.import_database(source, target)


def test_interrupted_publish_is_retryable(tmp_path, monkeypatch):
    source, target = tmp_path / "source.db", tmp_path / "osubot.sqlite3"
    with closing(sqlite3.connect(source)) as db:
        db.execute("CREATE TABLE nonebot_plugin_osubot_userdata(id INTEGER)")

    def fail_publish(*_args):
        raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(migration.os, "link", fail_publish)
        with pytest.raises(OSError, match="interrupted"):
            migration.import_database(source, target)
    assert not target.exists()
    assert not list(tmp_path.glob(".osu-import-*"))
    assert migration.import_database(source, target)
