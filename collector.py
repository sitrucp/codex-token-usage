from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import accounting

APP_DIR = Path(__file__).resolve().parent
CONFIG_PATH = APP_DIR / "config.json"
DEMO_ROLLOUT = APP_DIR / "examples" / "demo_rollout.jsonl"
DB_PATH = APP_DIR / "data" / ("usage.sqlite3" if CONFIG_PATH.is_file() else "demo.sqlite3")


def load_config() -> dict[str, Any]:
    if not CONFIG_PATH.exists():
        return {
            "timezone": "UTC",
            "sources": [{"name": "Demo", "rollout_file": str(DEMO_ROLLOUT)}],
        }
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def _open_db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    try:
        init_db(con)
    except Exception:
        con.close()
        raise
    return con


def init_db(con: sqlite3.Connection) -> None:
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS file_state (
            source_name TEXT NOT NULL,
            file_path TEXT NOT NULL,
            mtime_ns INTEGER NOT NULL,
            size_bytes INTEGER NOT NULL,
            parsed_at TEXT NOT NULL,
            PRIMARY KEY (source_name, file_path)
        );

        CREATE TABLE IF NOT EXISTS sessions (
            source_name TEXT NOT NULL,
            session_id TEXT NOT NULL,
            file_path TEXT NOT NULL,
            started_at TEXT,
            ended_at TEXT,
            cwd TEXT,
            project_label TEXT,
            title TEXT,
            originator TEXT,
            cli_version TEXT,
            PRIMARY KEY (source_name, session_id)
        );

        CREATE TABLE IF NOT EXISTS usage_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_name TEXT NOT NULL,
            file_path TEXT NOT NULL,
            session_id TEXT NOT NULL,
            ts TEXT NOT NULL,
            cwd TEXT,
            project_label TEXT,
            model TEXT,
            reasoning_effort TEXT,
            input_tokens INTEGER NOT NULL DEFAULT 0,
            cache_read_tokens INTEGER NOT NULL DEFAULT 0,
            fresh_input_tokens INTEGER NOT NULL DEFAULT 0,
            output_tokens INTEGER NOT NULL DEFAULT 0,
            reasoning_tokens INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_usage_ts ON usage_events(ts);
        CREATE INDEX IF NOT EXISTS idx_usage_project ON usage_events(project_label);
        CREATE INDEX IF NOT EXISTS idx_usage_session ON usage_events(session_id);
        CREATE INDEX IF NOT EXISTS idx_usage_model ON usage_events(model);
        CREATE INDEX IF NOT EXISTS idx_usage_source_path ON usage_events(source_name,file_path);

        CREATE TABLE IF NOT EXISTS project_flags (
            project_key TEXT PRIMARY KEY,
            watchlist INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS collector_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            files_scanned INTEGER NOT NULL DEFAULT 0,
            files_changed INTEGER NOT NULL DEFAULT 0,
            events_imported INTEGER NOT NULL DEFAULT 0,
            errors INTEGER NOT NULL DEFAULT 0,
            error_text TEXT
        );
        """
    )
    con.commit()
    accounting.migrate(con, DB_PATH.resolve())


def normalize_ts(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        # Best effort for seconds / ms / us.
        x = float(value)
        if x > 1e15:
            x /= 1e6
        elif x > 1e12:
            x /= 1e3
        try:
            return datetime.fromtimestamp(x, tz=timezone.utc).isoformat()
        except (OverflowError, OSError, ValueError):
            return None
    s = str(value).strip()
    if not s:
        return None
    try:
        # Keep timezone when present; assume UTC only if no timezone is supplied.
        normalized = s.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.isoformat()
    except ValueError:
        return s


def recursive_values(obj: Any, key: str) -> Iterable[Any]:
    if isinstance(obj, dict):
        if key in obj:
            yield obj[key]
        for v in obj.values():
            yield from recursive_values(v, key)
    elif isinstance(obj, list):
        for v in obj:
            yield from recursive_values(v, key)


def first_string(obj: Any, keys: list[str]) -> str | None:
    for key in keys:
        for value in recursive_values(obj, key):
            if isinstance(value, str) and value.strip():
                return value.strip()
    return None


def project_label_from_cwd(cwd: str | None) -> str:
    if not cwd:
        return "Unknown"
    cleaned = cwd.rstrip("\\/")
    if not cleaned:
        return cwd
    # Works for both Windows and POSIX-style paths without depending on host OS.
    parts = cleaned.replace("\\", "/").split("/")
    return parts[-1] or cleaned


def load_thread_titles(codex_home: Path) -> dict[str, dict[str, str | None]]:
    """Best-effort title/cwd lookup from Codex Desktop state_5.sqlite."""
    db = codex_home / "state_5.sqlite"
    if not db.exists():
        return {}
    result: dict[str, dict[str, str | None]] = {}
    try:
        uri = f"file:{db.as_posix()}?mode=ro"
        con = sqlite3.connect(uri, uri=True, timeout=2)
        con.row_factory = sqlite3.Row
        cols = {row[1] for row in con.execute("PRAGMA table_info(threads)")}
        if "id" not in cols:
            con.close()
            return result
        wanted = [c for c in ["id", "title", "cwd", "created_at", "updated_at"] if c in cols]
        sql = "SELECT " + ",".join(wanted) + " FROM threads"
        for row in con.execute(sql):
            sid = str(row["id"])
            result[sid] = {
                "title": row["title"] if "title" in wanted else None,
                "cwd": row["cwd"] if "cwd" in wanted else None,
            }
        con.close()
    except Exception:
        # Rollout JSONL remains the source of truth; title enrichment is optional.
        return {}
    return result


def get_db() -> sqlite3.Connection:
    with accounting.database_lock(DB_PATH):
        return _open_db()


parse_rollout = accounting.parse_rollout
ParseResult = accounting.ParseResult


def collect() -> dict[str, Any]:
    return accounting.collect(DB_PATH, load_config, _open_db, load_thread_titles)


if __name__ == "__main__":
    print(json.dumps(collect(), indent=2))
