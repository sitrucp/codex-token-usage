"""Versioned, non-destructive Codex usage accounting."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from collections import Counter
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 2
PARSER_VERSION = 2


def now():
    return datetime.now(timezone.utc).isoformat()


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def timestamp(value):
    if value is None:
        return None
    try:
        if isinstance(value, (int, float)):
            x = float(value)
            x /= 1e6 if x > 1e15 else 1e3 if x > 1e12 else 1
            return datetime.fromtimestamp(x, timezone.utc).isoformat()
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        return dt.replace(tzinfo=dt.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat()
    except (ValueError, OverflowError, OSError):
        return None


def label(cwd):
    return cwd.rstrip("\\/").replace("\\", "/").split("/")[-1] if cwd else "Unknown"


def legacy_key(source, ts, values):
    return digest([source, timestamp(ts), values])


def backup_database(path, destination=None):
    path = Path(path).resolve()
    destination = destination or path.parent / "backups" / f"{path.stem}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}.sqlite3"
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        raise FileExistsError(destination)
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as src, closing(sqlite3.connect(destination)) as dst:
        src.backup(dst)
        if dst.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise RuntimeError("Backup integrity check failed")
    return destination


@contextmanager
def database_lock(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a+b") as lock:
        lock.seek(0, os.SEEK_END)
        if not lock.tell():
            lock.write(b"0")
            lock.flush()
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Another collector or database migration is running") from exc
        try:
            yield
        finally:
            lock.seek(0)
            if os.name == "nt":
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock, fcntl.LOCK_UN)


def migrate(con, db_path):
    version = con.execute("PRAGMA user_version").fetchone()[0]
    if version > SCHEMA_VERSION:
        raise RuntimeError("Database was written by a newer application")
    if version == SCHEMA_VERSION:
        return
    if version == 1:
        if con.execute("SELECT count(*) FROM usage_events").fetchone()[0]:
            backup_database(db_path)
        upgrade_reconciliation_schema(con)
        return
    # The original tables are preserved verbatim, in addition to the external backup.
    if con.execute("SELECT count(*) FROM usage_events").fetchone()[0]:
        backup_database(db_path)
    with con:
        con.execute("BEGIN IMMEDIATE")
        for table in ("usage_events", "sessions", "file_state", "collector_runs"):
            con.execute(f"CREATE TABLE legacy_{table} AS SELECT * FROM {table}")
        for column in ("event_key TEXT", "legacy_key TEXT", "parser_version INTEGER NOT NULL DEFAULT 0",
                       "accounting_status TEXT NOT NULL DEFAULT 'legacy_unverified'", "reported_total_tokens INTEGER",
                       "turn_id TEXT", "cumulative_json TEXT", "raw_last_json TEXT", "accounting_method TEXT"):
            con.execute("ALTER TABLE usage_events ADD COLUMN "+column)
        con.execute("ALTER TABLE file_state ADD COLUMN parser_version INTEGER NOT NULL DEFAULT 0")
        con.execute("ALTER TABLE file_state ADD COLUMN content_sha256 TEXT")
        con.execute("ALTER TABLE sessions ADD COLUMN parent_thread_id TEXT")
        rows = con.execute("SELECT id,source_name,ts,input_tokens,cache_read_tokens,output_tokens,reasoning_tokens FROM usage_events").fetchall()
        con.executemany("UPDATE usage_events SET legacy_key=?,reported_total_tokens=total_tokens WHERE id=?",
                        [(legacy_key(r[1], r[2], tuple(r[3:])), r[0]) for r in rows])
        con.execute("CREATE INDEX idx_usage_legacy_key ON usage_events(legacy_key)")
        con.execute("CREATE UNIQUE INDEX idx_usage_event_key ON usage_events(event_key) WHERE event_key IS NOT NULL")
        con.execute("CREATE TABLE allowance_snapshots(snapshot_key TEXT PRIMARY KEY,source_name TEXT NOT NULL,session_id TEXT NOT NULL,ts TEXT NOT NULL,rate_limits_json TEXT NOT NULL)")
        con.execute("CREATE TABLE parse_diagnostics(source_name TEXT NOT NULL,file_path TEXT NOT NULL,checked_at TEXT NOT NULL,parser_version INTEGER NOT NULL,details_json TEXT NOT NULL,PRIMARY KEY(source_name,file_path))")
        con.execute("""CREATE VIEW accounted_usage AS SELECT id,source_name,file_path,session_id,ts,cwd,project_label,model,reasoning_effort,
            input_tokens,cache_read_tokens,fresh_input_tokens,output_tokens,reasoning_tokens,
            input_tokens+output_tokens AS total_tokens,reported_total_tokens,parser_version,accounting_status,turn_id
            FROM usage_events WHERE accounting_status IN ('active','legacy_unverified')""")
        con.execute("PRAGMA user_version=1")
    upgrade_reconciliation_schema(con)


def upgrade_reconciliation_schema(con):
    with con:
        con.execute("BEGIN IMMEDIATE")
        con.execute("""CREATE TABLE legacy_identity (
            source_name TEXT NOT NULL,file_path TEXT NOT NULL,canonical_session_id TEXT NOT NULL,
            evidence_path TEXT NOT NULL,evidence_sha256 TEXT NOT NULL,verified_at TEXT NOT NULL,
            PRIMARY KEY(source_name,file_path))""")
        con.execute("""CREATE TABLE reconciliation_actions (
            legacy_event_id INTEGER PRIMARY KEY,action TEXT NOT NULL,retained_legacy_id INTEGER,
            evidence_path TEXT NOT NULL,evidence_sha256 TEXT NOT NULL,recorded_at TEXT NOT NULL,
            details_json TEXT NOT NULL)""")
        con.execute("DROP VIEW accounted_usage")
        con.execute("""CREATE VIEW accounted_usage AS SELECT u.id,u.source_name,u.file_path,
            CASE WHEN u.accounting_status='legacy_unverified' THEN coalesce(m.canonical_session_id,u.session_id)
                 ELSE u.session_id END AS session_id,
            u.ts,u.cwd,u.project_label,u.model,u.reasoning_effort,u.input_tokens,u.cache_read_tokens,
            u.fresh_input_tokens,u.output_tokens,u.reasoning_tokens,u.input_tokens+u.output_tokens AS total_tokens,
            u.reported_total_tokens,u.parser_version,u.accounting_status,u.turn_id,
            u.session_id AS original_session_id,
            CASE WHEN m.canonical_session_id IS NOT NULL AND u.accounting_status='legacy_unverified'
                 THEN 'state_path_verified' ELSE NULL END AS identity_status
            FROM usage_events u LEFT JOIN legacy_identity m
            ON m.source_name=u.source_name AND m.file_path=u.file_path
            WHERE u.accounting_status IN ('active','legacy_unverified')""")
        con.execute("PRAGMA user_version=2")


def counters(usage):
    if not isinstance(usage, dict) or not usage:
        return None
    keys = ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens")
    values = []
    for key in keys:
        v = usage.get(key)
        if v is None and key == "cached_input_tokens":
            v = usage.get("cache_read_input_tokens", usage.get("cache_read_tokens", 0))
        if v is None and key == "reasoning_output_tokens":
            v = usage.get("reasoning_tokens", 0)
        v = 0 if v is None else v
        if isinstance(v, bool) or not isinstance(v, int) or v < 0:
            raise ValueError(f"Invalid token counter: {key}")
        values.append(v)
    inp, cache, out, reasoning = values
    if cache > inp or reasoning > out:
        raise ValueError("Token subset exceeds its input/output bucket")
    return tuple(values)


@dataclass
class ParseResult:
    session: dict
    events: list
    snapshots: list = field(default_factory=list)
    legacy_keys: set = field(default_factory=set)
    diagnostics: Counter = field(default_factory=Counter)
    content_sha256: str = ""
    legacy_session_id: str | None = None


def snapshot_lines(stream, byte_limit):
    remaining = byte_limit
    while remaining > 0:
        raw = stream.readline(remaining)
        if not raw:
            raise ValueError("Source shrank during snapshot read")
        remaining -= len(raw)
        yield raw


def prefix_sha256(path, byte_limit):
    remaining = byte_limit
    hasher = hashlib.sha256()
    with Path(path).open("rb") as stream:
        while remaining:
            chunk = stream.read(min(remaining, 1024*1024))
            if not chunk:
                return None
            remaining -= len(chunk)
            hasher.update(chunk)
    return hasher.hexdigest()


def parse_rollout(path, source_name, thread_index, byte_limit=None):
    path = Path(path)
    byte_limit = path.stat().st_size if byte_limit is None else byte_limit
    session = dict(source_name=source_name, session_id=None, file_path=str(path), started_at=None,
                   ended_at=None, cwd=None, project_label="Unknown", title=None, originator=None,
                   cli_version=None, parent_thread_id=None)
    result = ParseResult(session, [])
    model = effort = turn_id = previous = None
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for line_no, raw in enumerate(snapshot_lines(stream, byte_limit), 1):
            hasher.update(raw)
            if not raw.strip():
                continue
            try:
                rec = json.loads(raw)
            except (ValueError, UnicodeError) as exc:
                raise ValueError(f"Malformed/incomplete JSON at line {line_no}; prior data retained") from exc
            if not isinstance(rec, dict):
                raise ValueError(f"Non-object JSON at line {line_no}")
            p = rec.get("payload")
            if not isinstance(p, dict):
                continue
            kind = rec.get("type")
            ts = timestamp(rec.get("timestamp") or rec.get("recorded_at") or rec.get("time"))
            if ts:
                session["started_at"] = min(session["started_at"] or ts, ts)
                session["ended_at"] = max(session["ended_at"] or ts, ts)
            if kind == "session_meta":
                sid = p.get("id") or p.get("session_id")
                if not sid or session["session_id"] not in (None, str(sid)):
                    raise ValueError("Missing or conflicting session metadata")
                session["session_id"] = str(sid)
                result.legacy_session_id = str(p.get("session_id") or sid)
                for key in ("cwd", "originator", "cli_version", "parent_thread_id"):
                    session[key] = p.get(key)
                continue
            if kind == "turn_context":
                model = p.get("model") or p.get("model_id") or None
                effort = p.get("reasoning_effort") or p.get("effort") or None
                effort = effort.lower() if isinstance(effort, str) else None
                turn_id = p.get("turn_id")
                session["cwd"] = p.get("cwd") or session["cwd"]
            if kind != "event_msg" or p.get("type") != "token_count":
                continue
            if not session["session_id"] or not ts:
                raise ValueError(f"Token event lacks identity/timestamp at line {line_no}")
            limits = p.get("rate_limits")
            if isinstance(limits, dict) and limits:
                result.snapshots.append(dict(snapshot_key=digest([source_name,session["session_id"],ts,limits]),
                    source_name=source_name,session_id=session["session_id"],ts=ts,rate_limits_json=json.dumps(limits,sort_keys=True)))
            info = p.get("info") or {}
            if not isinstance(info, dict):
                raise ValueError(f"Invalid token info at line {line_no}")
            last_json, total_json = info.get("last_token_usage"), info.get("total_token_usage")
            last, total = counters(last_json), counters(total_json)
            if last is not None:
                result.legacy_keys.add(legacy_key(source_name,ts,last))
                reported = last_json.get("total_tokens")
                if reported is not None and reported != last[0]+last[2]:
                    result.diagnostics["reported_total_mismatch"] += 1
            if total is not None and previous == total:
                result.diagnostics["repeated_cumulative_skipped"] += 1
                continue
            if total is not None and previous is not None:
                delta = tuple(a-b for a,b in zip(total,previous))
                if delta[0] < 0 or delta[2] < 0:
                    chosen, method = (last if last is not None else total), "counter_reset"
                    result.diagnostics["counter_resets"] += 1
                else:
                    chosen, method = delta, "cumulative_delta"
                    if any(x < 0 for x in delta) or delta[1] > delta[0] or delta[3] > delta[2]:
                        raise ValueError(f"Inconsistent cumulative delta at line {line_no}")
            else:
                chosen = last if last is not None else total
                method = "last_usage" if last is not None else "cumulative_only"
            if total is not None:
                previous = total
            if chosen is None:
                continue
            if total is None:
                result.diagnostics["last_without_cumulative"] += 1
            inp, cache, out, reasoning = chosen
            if inp+out == 0:
                continue
            result.events.append(dict(source_name=source_name,file_path=str(path),session_id=session["session_id"],
                ts=ts,cwd=session["cwd"],project_label=label(session["cwd"]),
                model=str((last_json or {}).get("model") or model or "Unknown"),
                reasoning_effort=str((last_json or {}).get("reasoning_effort") or effort or "Unknown").lower(),
                input_tokens=inp,cache_read_tokens=cache,fresh_input_tokens=inp-cache,output_tokens=out,
                reasoning_tokens=reasoning,total_tokens=inp+out,
                event_key=digest([source_name,session["session_id"],ts,total if total is not None else last]),
                parser_version=PARSER_VERSION,accounting_status="active",turn_id=turn_id,
                reported_total_tokens=(last_json or {}).get("total_tokens"),
                cumulative_json=json.dumps(total_json,sort_keys=True) if total_json else None,
                raw_last_json=json.dumps(last_json,sort_keys=True) if last_json else None,accounting_method=method))
    if not session["session_id"]:
        raise ValueError("Not a rollout: no session_meta")
    indexed = thread_index.get(session["session_id"],{})
    session["title"] = indexed.get("title")
    session["cwd"] = session["cwd"] or indexed.get("cwd")
    session["project_label"] = label(session["cwd"])
    for e in result.events:
        if not e["cwd"]:
            e["cwd"],e["project_label"] = session["cwd"],session["project_label"]
    result.content_sha256 = hasher.hexdigest()
    return result


def import_parsed(con, parsed, stat, manage_transaction=True):
    s = parsed.session
    source,path,sid = s["source_name"],s["file_path"],s["session_id"]
    with con if manage_transaction else nullcontext():
        con.execute("UPDATE usage_events SET accounting_status='superseded' WHERE source_name=? AND file_path=? AND accounting_status='active'",(source,path))
        con.execute("UPDATE usage_events SET accounting_status='superseded' WHERE source_name=? AND file_path=? AND accounting_status='legacy_unverified'",(source,path))
        for key in parsed.legacy_keys:
            con.execute("UPDATE usage_events SET accounting_status='superseded' WHERE legacy_key=? AND source_name=? AND session_id IN (?,?) AND accounting_status='legacy_unverified'",(key,source,sid,parsed.legacy_session_id))
        con.execute("""INSERT INTO sessions(source_name,session_id,file_path,started_at,ended_at,cwd,project_label,title,originator,cli_version,parent_thread_id)
            VALUES (:source_name,:session_id,:file_path,:started_at,:ended_at,:cwd,:project_label,:title,:originator,:cli_version,:parent_thread_id)
            ON CONFLICT(source_name,session_id) DO UPDATE SET file_path=excluded.file_path,
            started_at=min(coalesce(sessions.started_at,excluded.started_at),coalesce(excluded.started_at,sessions.started_at)),
            ended_at=max(coalesce(sessions.ended_at,excluded.ended_at),coalesce(excluded.ended_at,sessions.ended_at)),
            cwd=coalesce(excluded.cwd,sessions.cwd),project_label=excluded.project_label,title=coalesce(excluded.title,sessions.title),
            originator=excluded.originator,cli_version=excluded.cli_version,parent_thread_id=excluded.parent_thread_id""",s)
        imported = 0
        for e in parsed.events:
            if not con.execute("SELECT 1 FROM usage_events WHERE event_key=?",(e["event_key"],)).fetchone():
                imported += 1
            columns = list(e)
            con.execute("INSERT INTO usage_events("+",".join(columns)+") VALUES ("+",".join(":"+k for k in columns)+") ON CONFLICT(event_key) WHERE event_key IS NOT NULL DO UPDATE SET "+",".join(k+"=excluded."+k for k in columns if k!="event_key"),e)
        con.executemany("INSERT OR IGNORE INTO allowance_snapshots VALUES (:snapshot_key,:source_name,:session_id,:ts,:rate_limits_json)",parsed.snapshots)
        con.execute("INSERT OR REPLACE INTO file_state(source_name,file_path,mtime_ns,size_bytes,parsed_at,parser_version,content_sha256) VALUES (?,?,?,?,?,?,?)",
                    (source,path,stat.st_mtime_ns,stat.st_size,now(),PARSER_VERSION,parsed.content_sha256))
        con.execute("INSERT OR REPLACE INTO parse_diagnostics VALUES (?,?,?,?,?)",(source,path,now(),PARSER_VERSION,json.dumps(parsed.diagnostics,sort_keys=True)))
    return imported


def collect(db_path, load_config, open_db, load_titles):
    with database_lock(db_path), closing(open_db()) as con:
        started = now()
        run_id = con.execute("INSERT INTO collector_runs(started_at) VALUES (?)",(started,)).lastrowid
        con.commit()
        scanned = changed = imported = 0
        errors,warnings = [],[]
        for source in load_config().get("sources",[]):
            if not source.get("enabled",True):
                continue
            name = source.get("name","Codex")
            if "rollout_file" in source:
                files = [Path(source["rollout_file"])]
                index = {}
            else:
                home = Path(os.path.expandvars(os.path.expanduser(source["codex_home"])))
                roots = (home / "sessions", home / "archived_sessions")
                if not any(root.is_dir() for root in roots):
                    errors.append(f"{name}: no session directories at {home}")
                    continue
                index = load_titles(home)
                files = (path for root in roots for path in sorted(root.rglob("rollout-*.jsonl")))
            for path in files:
                scanned += 1
                try:
                    stat = path.stat()
                    old = con.execute("SELECT * FROM file_state WHERE source_name=? AND file_path=?",(name,str(path))).fetchone()
                    if old and old["mtime_ns"]==stat.st_mtime_ns and old["size_bytes"]==stat.st_size and old["parser_version"]==PARSER_VERSION:
                        continue
                    changed += 1
                    if old and stat.st_size < old["size_bytes"]:
                        raise ValueError("Source shrank; prior events retained, file not reimported")
                    parsed = parse_rollout(path,name,index,byte_limit=stat.st_size)
                    after = path.stat()
                    if (stat.st_size,stat.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):
                        if after.st_size > stat.st_size and prefix_sha256(path,stat.st_size)==parsed.content_sha256:
                            warnings.append(f"{path}: appended during parse; imported verified prefix, later records will be read next refresh")
                        else:
                            warnings.append(f"{path}: changed during parse; prior data retained, retry next refresh")
                            continue
                    imported += import_parsed(con,parsed,stat)
                except Exception as exc:
                    con.rollback()
                    errors.append(f"{path}: {type(exc).__name__}: {exc}")
        finished = now()
        con.execute("UPDATE collector_runs SET finished_at=?,files_scanned=?,files_changed=?,events_imported=?,errors=?,error_text=? WHERE id=?",
                    (finished,scanned,changed,imported,len(errors),"\n".join((errors+warnings)[:100]),run_id))
        con.commit()
        return dict(started_at=started,finished_at=finished,files_scanned=scanned,files_changed=changed,
                    events_imported=imported,errors=len(errors),error_messages=errors,warnings=warnings)
