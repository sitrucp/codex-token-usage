import hashlib
import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path

import accounting
import collector
import reconciliation
import test_accounting as fixtures
from test_accounting import token, usage, TS


class ReconciliationTests(unittest.TestCase):
    setUp = fixtures.AccountingTests.setUp
    tearDown = fixtures.AccountingTests.tearDown
    write = fixtures.AccountingTests.write
    sql = fixtures.AccountingTests.sql

    def seed(self, path="missing", sid="parent", ts=TS, amount=100):
        with closing(collector.get_db()) as con:
            columns = ["source_name","file_path","session_id","ts","cwd","project_label","model","reasoning_effort",
                       "input_tokens","cache_read_tokens","fresh_input_tokens","output_tokens","reasoning_tokens","total_tokens"]
            values = ["test",path,sid,ts,"/demo/sample-project","demo","gpt-test","high",amount,80,amount-80,10,5,amount+10]
            key=accounting.legacy_key("test",ts,(amount,80,10,5))
            cur=con.execute("INSERT INTO usage_events("+",".join(columns)+",legacy_key,reported_total_tokens) VALUES ("+
                            ",".join("?" for _ in range(len(columns)+2))+")",values+[key,amount+10])
            con.execute("INSERT INTO legacy_usage_events SELECT "+",".join(["id"]+columns)+" FROM usage_events WHERE id=?",(cur.lastrowid,))
            con.commit()
            return cur.lastrowid

    def plan(self, identities=None):
        evidence=self.root/"evidence.json"
        evidence.write_text(json.dumps({"matched":identities or []}))
        return {"identity_evidence_path":str(evidence),
                "identity_evidence_sha256":hashlib.sha256(evidence.read_bytes()).hexdigest(),
                "identities":identities or [],"recoveries":[],"duplicates":[]}

    def test_exact_duplicates_preserved_idempotently_and_distinct_times_survive(self):
        first=self.seed();second=self.seed();self.seed(ts="2026-11-12T12:00:01Z")
        with closing(sqlite3.connect(self.db)) as con:duplicates=reconciliation.exact_duplicates(con)
        self.assertEqual([(r["id"],r["keeper"]) for r in duplicates],[(second,first)])
        plan=self.plan();plan["duplicates"]=duplicates
        result=reconciliation.apply_plan(self.db,plan)
        self.assertEqual(result["duplicate_rows_excluded"],1)
        self.assertEqual(result["unreconciled_remaining"],2)
        self.assertEqual(self.sql("SELECT count(*) FROM usage_events")[0][0],3)
        self.assertEqual(self.sql("SELECT count(*) FROM legacy_usage_events")[0][0],3)
        self.assertEqual(reconciliation.apply_plan(self.db,plan)["duplicate_rows_excluded"],0)
        self.assertEqual(self.sql("SELECT count(*) FROM reconciliation_actions")[0][0],1)

    def test_identity_overlay_corrects_parent_without_certifying_tokens(self):
        self.seed(path=str(self.path))
        item={"source_name":"test","file_path":str(self.path),"canonical_session_id":"child",
              "state_title":"Child title","state_cwd":"/demo/sample-project","parent_thread_id":"parent"}
        result=reconciliation.apply_plan(self.db,self.plan([item]))
        self.assertEqual(result["unreconciled_remaining"],1)
        self.assertEqual(self.sql("SELECT session_id FROM usage_events")[0][0],"parent")
        self.assertEqual(self.sql("SELECT session_id,original_session_id,identity_status FROM accounted_usage")[0],
                         ("child","parent","state_path_verified"))
        self.assertEqual(self.sql("SELECT session_id FROM legacy_usage_events")[0][0],"parent")

    def test_raw_recovery_keeps_original_and_is_idempotent(self):
        self.write([token(usage(),usage())]);event=self.seed(path=str(self.path))
        parsed=accounting.parse_rollout(self.path,"test",{})
        plan=self.plan();plan["recoveries"]=[{"path":str(self.path),"source_name":"test",
            "content_sha256":parsed.content_sha256,"legacy_ids":[event]}]
        result=reconciliation.apply_plan(self.db,plan)
        self.assertEqual(result["raw_rows_recovered"],1)
        self.assertEqual(result["unreconciled_remaining"],0)
        self.assertEqual(self.sql("SELECT total_tokens FROM accounted_usage")[0][0],110)
        self.assertEqual(self.sql("SELECT count(*) FROM legacy_usage_events")[0][0],1)
        self.assertEqual(reconciliation.apply_plan(self.db,plan)["raw_rows_recovered"],0)

    def test_false_duplicate_rolls_back_the_entire_batch(self):
        first=self.seed();self.seed();third=self.seed(amount=120)
        with closing(sqlite3.connect(self.db)) as con:duplicates=reconciliation.exact_duplicates(con)
        bad={**duplicates[0],"id":third,"keeper":first}
        plan=self.plan();plan["duplicates"]=duplicates+[bad]
        with self.assertRaisesRegex(ValueError,"Duplicate proof"):reconciliation.apply_plan(self.db,plan)
        self.assertEqual(self.sql("SELECT count(*) FROM reconciliation_actions")[0][0],0)
        self.assertEqual(self.sql("SELECT count(*) FROM usage_events WHERE accounting_status='legacy_unverified'")[0][0],3)

    def test_tampered_identity_evidence_is_rejected(self):
        self.seed();plan=self.plan()
        Path(plan["identity_evidence_path"]).write_text("{}")
        with self.assertRaisesRegex(ValueError,"Identity evidence changed"):reconciliation.apply_plan(self.db,plan)

    def test_partial_raw_source_cannot_hide_unmatched_history(self):
        self.write([token(usage(),usage())]);first=self.seed(path=str(self.path))
        second=self.seed(path=str(self.path),ts="2026-11-12T12:00:01Z")
        parsed=accounting.parse_rollout(self.path,"test",{})
        plan=self.plan();plan["recoveries"]=[{"path":str(self.path),"source_name":"test",
            "content_sha256":parsed.content_sha256,"legacy_ids":[first,second]}]
        with self.assertRaisesRegex(ValueError,"does not prove every legacy row"):
            reconciliation.apply_plan(self.db,plan)
        self.assertEqual(self.sql("SELECT count(*) FROM accounted_usage")[0][0],2)
        self.assertEqual(self.sql("SELECT count(*) FROM reconciliation_actions")[0][0],0)


if __name__=="__main__":
    unittest.main()
