"""Small SQLite helpers for durable, idempotent consumer updates."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Callable


PROJECT_DIR = Path(__file__).resolve().parent


def database_path(name: str) -> Path:
    configured_dir = os.getenv("DATA_DIR")
    data_dir = Path(configured_dir).expanduser() if configured_dir else PROJECT_DIR / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    return data_dir / f"{name}.sqlite3"


def ensure_schema(path: Path, schema: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path, timeout=30) as connection:
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS processed_messages (
                event_id TEXT PRIMARY KEY,
                processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        connection.executescript(schema)


def apply_once(path: Path, event_id: str, update: Callable[[sqlite3.Connection], None]) -> bool:
    """Apply an aggregate update once per event ID in a single SQLite transaction."""
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=30)
    try:
        connection.execute("BEGIN IMMEDIATE")
        cursor = connection.execute(
            "INSERT OR IGNORE INTO processed_messages (event_id) VALUES (?)",
            (event_id,),
        )
        if cursor.rowcount == 0:
            connection.commit()
            return False

        update(connection)
        connection.commit()
        return True
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
