"""One-time migration of a potentially live AiriBot SQLite database."""

import os
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory


def import_database(source: Path, target: Path) -> bool:
    """Publish a checked snapshot without replacing a previous import."""
    if target.exists() or not source.is_file():
        return False

    with TemporaryDirectory(dir=target.parent, prefix=".osu-import-") as folder:
        snapshot = Path(folder) / target.name
        # Read committed pages through SQLite, including those still in the WAL.
        with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            with closing(sqlite3.connect(snapshot)) as copy:
                db.backup(copy)
                if copy.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                    raise sqlite3.DatabaseError("AiriBot snapshot failed SQLite quick_check")
                if not copy.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name IN "
                    "('nonebot_plugin_osubot_userdata', 'nonebot_plugin_osubot_sbuserdata', "
                    "'nonebot_plugin_osubot_infodata')"
                ).fetchone():
                    raise sqlite3.DatabaseError("AiriBot database contains no OSUBot tables")

        # The staging directory is on the same volume. A competing import wins
        # atomically, even if it created the destination while we were copying.
        try:
            os.link(snapshot, target)
        except FileExistsError:
            return False
    return True
