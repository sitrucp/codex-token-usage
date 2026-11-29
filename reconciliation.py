"""Evidence-based, reversible reconciliation of preserved legacy usage."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import accounting

EXACT_FIELDS = (
    "source_name", "file_path", "session_id", "ts", "cwd", "project_label", "model",
    "reasoning_effort", "input_tokens", "cache_read_tokens", "fresh_input_tokens",
    "output_tokens", "reasoning_tokens", "total_tokens",
)


def exact_duplicates(con):
    """Only identical stored records in the same file/chat; never fuzzy token matching."""
    con.row_factory = sqlite3.Row
    fields = ",".join(EXACT_FIELDS)
    groups = con.execute(
        "SELECT min(id) keeper FROM usage_events WHERE accounting_status='legacy_unverified' "
        "GROUP BY "+fields+" HAVING count(*)>1"
    ).fetchall()
    result = []
    for group in groups:
        keeper = con.execute("SELECT * FROM usage_events WHERE id=?", (group["keeper"],)).fetchone()
        where = " AND ".join(k+" IS ?" for k in EXACT_FIELDS)
        rows = con.execute("SELECT id FROM usage_events WHERE accounting_status='legacy_unverified' AND "+where,
                           tuple(keeper[k] for k in EXACT_FIELDS)).fetchall()
        evidence = accounting.digest({k: keeper[k] for k in EXACT_FIELDS})
        result.extend({"id": r["id"], "keeper": keeper["id"], "evidence_sha256": evidence}
                      for r in rows if r["id"] != keeper["id"])
    return result


def apply_plan(db_path, plan):
    """Back up first, then apply all row/status changes in one transaction."""
    db_path = Path(db_path).resolve()
    with accounting.database_lock(db_path):
        backup = accounting.backup_database(db_path)
        with closing(sqlite3.connect(db_path)) as con:
            con.row_factory = sqlite3.Row
            accounting.migrate(con, db_path)
            evidence_path = Path(plan["identity_evidence_path"])
            if hashlib.sha256(evidence_path.read_bytes()).hexdigest() != plan["identity_evidence_sha256"]:
                raise ValueError("Identity evidence changed after planning")
            evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
            identity_fields = ("file_path", "canonical_session_id", "state_title", "state_cwd", "parent_thread_id")
            proven = {tuple(r.get(k) for k in identity_fields) for r in evidence["matched"]}
            if any(tuple(r.get(k) for k in identity_fields) not in proven for r in plan["identities"]):
                raise ValueError("Planned identity is not present in the source evidence")
            recoveries = []
            for recovery in plan["recoveries"]:
                path = Path(recovery["path"])
                stat = path.stat()
                parsed = accounting.parse_rollout(path, recovery["source_name"], {}, byte_limit=stat.st_size)
                if (parsed.content_sha256 != recovery["content_sha256"] or
                        accounting.prefix_sha256(path, stat.st_size) != parsed.content_sha256):
                    raise ValueError("Recovery source changed after planning")
                rows = con.execute(
                    "SELECT id,legacy_key FROM usage_events WHERE source_name=? AND file_path=? "
                    "AND accounting_status='legacy_unverified'", (recovery["source_name"], str(path))
                ).fetchall()
                if any(r["legacy_key"] not in parsed.legacy_keys for r in rows):
                    raise ValueError("Recovery source does not prove every legacy row in this file")
                if rows and sorted(r["id"] for r in rows) != sorted(recovery["legacy_ids"]):
                    raise ValueError("Recovery rows changed after planning")
                recoveries.append((recovery, parsed, stat, rows))

            stats = dict(duplicate_rows_excluded=0, raw_rows_recovered=0, canonical_events_added=0,
                         identity_files_mapped=0)
            with con:
                con.execute("BEGIN IMMEDIATE")
                for item in plan["duplicates"]:
                    prior = con.execute("SELECT action FROM reconciliation_actions WHERE legacy_event_id=?",
                                        (item["id"],)).fetchone()
                    if prior:
                        if prior["action"] != "exact_stored_duplicate":
                            raise ValueError("Conflicting prior reconciliation action")
                        continue
                    duplicate = con.execute("SELECT * FROM usage_events WHERE id=?", (item["id"],)).fetchone()
                    keeper = con.execute("SELECT * FROM usage_events WHERE id=?", (item["keeper"],)).fetchone()
                    if (not duplicate or not keeper or duplicate["id"] == keeper["id"] or
                            duplicate["accounting_status"] != "legacy_unverified" or
                            keeper["accounting_status"] != "legacy_unverified" or
                            any(duplicate[k] != keeper[k] for k in EXACT_FIELDS) or
                            accounting.digest({k: keeper[k] for k in EXACT_FIELDS}) != item["evidence_sha256"]):
                        raise ValueError("Duplicate proof no longer holds")
                    con.execute("UPDATE usage_events SET accounting_status='superseded' WHERE id=?", (item["id"],))
                    con.execute("INSERT INTO reconciliation_actions VALUES (?,?,?,?,?,?,?)",
                                (item["id"], "exact_stored_duplicate", item["keeper"], "legacy_usage_events",
                                 item["evidence_sha256"], accounting.now(), json.dumps({"rule": "all original fields equal"})))
                    stats["duplicate_rows_excluded"] += 1

                for recovery, parsed, stat, rows in recoveries:
                    if not rows:
                        continue
                    stats["canonical_events_added"] += accounting.import_parsed(
                        con, parsed, stat, manage_transaction=False)
                    for row in rows:
                        con.execute("INSERT INTO reconciliation_actions VALUES (?,?,?,?,?,?,?)",
                                    (row["id"], "matched_raw_rollout", None, recovery["path"],
                                     parsed.content_sha256, accounting.now(),
                                     json.dumps({"legacy_key": row["legacy_key"], "parser_version": accounting.PARSER_VERSION})))
                    stats["raw_rows_recovered"] += len(rows)

                for item in plan["identities"]:
                    source, path, sid = item["source_name"], item["file_path"], item["canonical_session_id"]
                    existing = con.execute("SELECT canonical_session_id FROM legacy_identity WHERE source_name=? AND file_path=?",
                                           (source, path)).fetchone()
                    if existing and existing[0] != sid:
                        raise ValueError("Conflicting canonical session mapping")
                    if not existing:
                        stats["identity_files_mapped"] += 1
                    con.execute("INSERT OR IGNORE INTO legacy_identity VALUES (?,?,?,?,?,?)",
                                (source, path, sid, str(evidence_path), plan["identity_evidence_sha256"], accounting.now()))
                    bounds = con.execute("SELECT min(ts),max(ts) FROM usage_events WHERE source_name=? AND file_path=?",
                                         (source, path)).fetchone()
                    con.execute("""INSERT INTO sessions(source_name,session_id,file_path,started_at,ended_at,cwd,project_label,title,parent_thread_id)
                        VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(source_name,session_id) DO UPDATE SET
                        title=coalesce(excluded.title,sessions.title),
                        started_at=min(coalesce(sessions.started_at,excluded.started_at),coalesce(excluded.started_at,sessions.started_at)),
                        ended_at=max(coalesce(sessions.ended_at,excluded.ended_at),coalesce(excluded.ended_at,sessions.ended_at)),
                        parent_thread_id=coalesce(excluded.parent_thread_id,sessions.parent_thread_id)""",
                        (source, sid, path, bounds[0], bounds[1], item["state_cwd"],
                         accounting.label(item["state_cwd"]), item["state_title"], item.get("parent_thread_id")))
                if con.execute("SELECT count(*) FROM accounted_usage WHERE total_tokens!=input_tokens+output_tokens").fetchone()[0]:
                    raise ValueError("Accounting invariant failed")
            stats["backup"] = str(backup)
            stats["unreconciled_remaining"] = con.execute(
                "SELECT count(*) FROM usage_events WHERE accounting_status='legacy_unverified'").fetchone()[0]
            return stats
