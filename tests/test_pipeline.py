import tempfile,unittest
from pathlib import Path
from financial_lakehouse.pipeline import Pipeline,generate,parse
class Tests(unittest.TestCase):
    def setUp(self):
        self.t=tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);self.w=Pipeline(Path(self.t.name)/"db.sqlite3")
    def test_ingest(self):
        self.assertEqual(self.w.ingest(generate(100)).accepted,100);self.assertTrue(self.w.report()["reconciled"])
    def test_replay(self):
        events=generate(50);self.w.ingest(events);self.assertEqual(self.w.ingest(events).duplicates,50);self.assertEqual(self.w.report()["accepted_events"],50)
    def test_conflict(self):
        e=generate(1)[0];self.w.ingest([e]);s=self.w.ingest([{**e,"amount_cents":99}]);self.assertEqual((s.conflicts,s.quarantined),(1,1));self.assertEqual(self.w.report()["accepted_events"],1)
    def test_invalid(self):
        s=self.w.ingest([{**generate(1)[0],"amount_cents":-1}]);self.assertEqual(s.quarantined,1);self.assertEqual(self.w.report()["accepted_events"],0)
    def test_no_float_cents(self):
        with self.assertRaises(ValueError):parse({**generate(1)[0],"amount_cents":1.5})
    def test_timezone(self):
        with self.assertRaises(ValueError):parse({**generate(1)[0],"occurred_at":"2026-01-01T00:00:00"})
    def test_late(self):
        e=generate(10);self.w.ingest(e[5:]);s=self.w.ingest(e[:5]);self.assertEqual(s.late,5);self.assertEqual(self.w.report()["accepted_events"],10)
    def test_partition_recompute(self):
        e=generate(21);s=self.w.ingest(e[:20]);self.assertEqual(s.recomputed_partitions,20)
        self.assertEqual(self.w.ingest(e[20:]).recomputed_partitions,1)
    def test_integer_money(self):
        e=generate(100);self.w.ingest(e);self.assertEqual(self.w.report()["net_cents"],sum(parse(x)["signed_cents"] for x in e))
    def test_reopen(self):
        self.w.ingest(generate(2));self.assertEqual(Pipeline(self.w.path).report()["accepted_events"],2)
    def test_quarantine_replay(self):
        e={**generate(1)[0],"currency":"EUR"};self.w.ingest([e]);self.w.ingest([e]);self.assertEqual(self.w.report()["quarantine_count"],1)
    def test_transaction_rollback(self):
        e=generate(2)
        with self.assertRaises(ValueError):self.w.ingest([e[0],{**e[1],"amount_cents":float("nan")}])
        self.assertEqual(self.w.report()["accepted_events"],0)
if __name__=="__main__":unittest.main()
