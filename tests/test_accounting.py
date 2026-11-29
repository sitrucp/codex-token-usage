"""Accounting regression tests. Every write uses a temporary database."""
import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import accounting
import collector

TS = "2026-11-12T12:00:00Z"


def rec(kind, payload, ts=TS):
    return {"type":kind,"timestamp":ts,"payload":payload}


def usage(inp=100, out=10, cached=80, reasoning=5):
    return dict(input_tokens=inp, cached_input_tokens=cached, output_tokens=out,
                reasoning_output_tokens=reasoning,total_tokens=inp+out)


def token(last=None, cumulative=None, ts=TS):
    return rec("event_msg",dict(type="token_count",info=dict(last_token_usage=last,total_token_usage=cumulative),
        rate_limits={"primary":{"used_percent":10,"window_minutes":300}}),ts)


class AccountingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="usage-regression-")
        self.root = Path(self.tmp.name)
        self.home = self.root/"home"
        self.sessions = self.home/"sessions"
        self.sessions.mkdir(parents=True)
        self.path = self.sessions/"rollout-test.jsonl"
        self.db = self.root/"usage.sqlite3"
        self.config = self.root/"config.json"
        self.config.write_text(json.dumps({"sources":[{"name":"test","codex_home":str(self.home)}]}))
        self.meta = rec("session_meta",dict(id="child",session_id="parent",parent_thread_id="parent",cwd="/demo/sample-project"))
        self.context = rec("turn_context",dict(model="gpt-test",effort="high",turn_id="turn1"))
        self.patches = [patch.object(collector,"DB_PATH",self.db),patch.object(collector,"CONFIG_PATH",self.config)]
        for p in self.patches:p.start()

    def tearDown(self):
        for p in self.patches:p.stop()
        self.tmp.cleanup()

    def write(self, rows, path=None):
        path = path or self.path
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text("".join(json.dumps(r)+"\n" for r in [self.meta,self.context]+rows))
        return path

    def parse(self):
        return collector.parse_rollout(self.path,"test",{})

    def sql(self, query):
        with closing(sqlite3.connect(self.db)) as con:
            return con.execute(query).fetchall()

    def test_child_identity_and_metadata(self):
        self.write([rec("response_item",{"unrelated":{"model":"gpt-other","effort":"low"}}),
                    rec("turn_context",{"model":"gpt-test","effort":"ultra"}),token(usage(),usage())])
        r=self.parse()
        self.assertEqual(r.session["session_id"],"child")
        self.assertEqual(r.events[0]["model"],"gpt-test")
        self.assertEqual(r.events[0]["reasoning_effort"],"ultra")

    def test_repeated_cumulative_and_buckets(self):
        self.write([token(usage(),usage()),token(usage(),usage(),"2026-11-12T12:00:01Z")])
        r=self.parse()
        self.assertEqual(len(r.events),1)
        self.assertEqual(r.events[0]["total_tokens"],110)
        self.assertEqual(r.events[0]["fresh_input_tokens"],20)
        self.assertEqual(r.diagnostics["repeated_cumulative_skipped"],1)
        self.assertEqual(len(r.snapshots),2)

    def test_deltas_resets_cumulative_only_and_reported_anomalies(self):
        bad=usage();bad["total_tokens"]=999
        self.write([token(bad,usage()),token(None,usage(200,20,160,10),"2026-11-12T12:00:01Z"),
                    token(usage(50,8,20,2),usage(50,8,20,2),"2026-11-12T12:00:02Z")])
        r=self.parse()
        self.assertEqual(sum(e["total_tokens"] for e in r.events),278)
        self.assertEqual(r.events[0]["reported_total_tokens"],999)
        self.assertEqual(r.diagnostics["counter_resets"],1)
        self.write([token(None,usage())])
        self.assertEqual(self.parse().events[0]["total_tokens"],110)

    def test_first_event_does_not_charge_inherited_cumulative(self):
        self.write([token(usage(),usage(10000,1000,8000,500))])
        self.assertEqual(self.parse().events[0]["total_tokens"],110)

    def test_refresh_copy_rename_archive_and_append(self):
        self.write([token(usage(),usage())])
        self.assertEqual(collector.collect()["events_imported"],1)
        self.assertEqual(collector.collect()["events_imported"],0)
        moved=self.sessions/"rollout-renamed.jsonl"
        self.path.rename(moved)
        self.assertEqual(collector.collect()["events_imported"],0)
        (self.home/"archived_sessions").mkdir(exist_ok=True)
        shutil.copy2(moved,self.home/"archived_sessions"/"rollout-copy.jsonl")
        self.assertEqual(collector.collect()["events_imported"],0)
        self.assertEqual(self.sql("SELECT sum(total_tokens) FROM accounted_usage")[0][0],110)
        self.write([token(usage(),usage()),token(usage(),usage(200,20,160,10),"2026-11-12T12:00:01Z")],moved)
        self.assertEqual(collector.collect()["events_imported"],1)
        self.assertEqual(self.sql("SELECT sum(total_tokens) FROM accounted_usage")[0][0],220)
        self.assertEqual(self.sql("SELECT count(*) FROM allowance_snapshots")[0][0],2)

    def test_truncated_corrupt_and_missing_files_retain_data(self):
        self.write([token(usage(),usage())]);collector.collect()
        original=self.path.read_bytes()
        with self.path.open("ab") as f:f.write(b'{"type":')
        self.assertEqual(collector.collect()["errors"],1)
        self.assertEqual(self.sql("SELECT sum(total_tokens) FROM accounted_usage")[0][0],110)
        self.path.write_bytes(original[:30])
        self.assertEqual(collector.collect()["errors"],1)
        self.path.unlink();collector.collect()
        self.assertEqual(self.sql("SELECT sum(total_tokens) FROM accounted_usage")[0][0],110)

    def test_lock_excludes_other_collector(self):
        with accounting.database_lock(self.db):
            with self.assertRaisesRegex(RuntimeError,"Another collector"):collector.collect()

    def test_append_during_parse_imports_only_verified_complete_prefix(self):
        self.write([token(usage(),usage())])
        original=accounting.parse_rollout
        def append_after_snapshot(*args,**kwargs):
            parsed=original(*args,**kwargs)
            with self.path.open('a') as stream:
                stream.write(json.dumps(token(usage(),usage(200,20,160,10),'2026-11-12T12:00:01Z'))+'\n')
            return parsed
        with patch.object(accounting,'parse_rollout',append_after_snapshot):
            result=collector.collect()
        self.assertEqual(result['errors'],0)
        self.assertTrue(result['warnings'])
        self.assertEqual(self.sql('SELECT sum(total_tokens) FROM accounted_usage')[0][0],110)
        self.assertEqual(collector.collect()['events_imported'],1)
        self.assertEqual(self.sql('SELECT sum(total_tokens) FROM accounted_usage')[0][0],220)

    def test_rewrite_during_parse_cannot_replace_prior_data(self):
        self.write([token(usage(),usage())]);collector.collect()
        self.write([token(usage(),usage()),token(usage(),usage(200,20,160,10),'2026-11-12T12:00:01Z')])
        original=accounting.parse_rollout
        def rewrite_after_snapshot(*args,**kwargs):
            parsed=original(*args,**kwargs)
            self.write([token(usage(200),usage(200)),token(usage(),usage(300,20,160,10),'2026-11-12T12:00:01Z')])
            with self.path.open('a') as stream:stream.write(' '*100)
            return parsed
        with patch.object(accounting,'parse_rollout',rewrite_after_snapshot):
            result=collector.collect()
        self.assertEqual(result['events_imported'],0)
        self.assertTrue(result['warnings'])
        self.assertEqual(self.sql('SELECT sum(total_tokens) FROM accounted_usage')[0][0],110)

    def test_invalid_counter_quarantines_whole_file(self):
        invalid=usage();invalid["cached_input_tokens"]=101
        self.write([token(invalid,usage())])
        self.assertEqual(collector.collect()["errors"],1)
        self.assertEqual(self.sql("SELECT count(*) FROM accounted_usage")[0][0],0)

    def test_migration_retains_original_rows_and_reconciles_available_only(self):
        # Initialize the original five-table schema, with no external backup dependency.
        self.write([token(usage(),usage())])
        with patch.object(accounting,"migrate",lambda *args:None),closing(collector._open_db()) as con:
            con.execute("INSERT INTO sessions(source_name,session_id,file_path) VALUES (?,?,?)",("test","parent",str(self.path)))
            con.execute("INSERT INTO usage_events(source_name,file_path,session_id,ts,input_tokens,cache_read_tokens,fresh_input_tokens,output_tokens,reasoning_tokens,total_tokens) VALUES (?,?,?, ?,100,80,20,10,5,110)",("test",str(self.path),"parent",TS))
            con.commit()
        with closing(sqlite3.connect(self.db)) as con:
            con.execute("INSERT INTO usage_events(source_name,file_path,session_id,ts,input_tokens,cache_read_tokens,fresh_input_tokens,output_tokens,reasoning_tokens,total_tokens) VALUES ('test','missing','missing','2026-01-01T00:00:00Z',10,0,10,2,0,99)")
            con.commit()
        result=collector.collect()
        self.assertEqual(result["errors"],0)
        self.assertEqual(self.sql("SELECT count(*) FROM legacy_usage_events")[0][0],2)
        self.assertEqual(self.sql("SELECT total_tokens FROM legacy_usage_events WHERE file_path='missing'")[0][0],99)
        self.assertEqual(self.sql("SELECT total_tokens,reported_total_tokens FROM accounted_usage WHERE file_path='missing'")[0],(12,99))
        self.assertEqual(self.sql("SELECT count(*) FROM accounted_usage")[0][0],2)
        self.assertEqual(len(list((self.root/"backups").glob("*.sqlite3"))),1)


if __name__=="__main__":
    unittest.main(verbosity=2)
