import unittest
from financial_lakehouse.streaming import decode
class TransportTests(unittest.TestCase):
    def test_invalid_payloads_are_quarantinable(self):
        from financial_lakehouse.pipeline import Pipeline
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as t:
            w=Pipeline(Path(t)/"test.sqlite")
            raw=[decode(b"{invalid"),decode(b'{"price":NaN}'),decode(b'["not","event"]')]
            self.assertEqual(w.ingest(raw).quarantined,3)
            self.assertEqual(w.ingest(raw).quarantined,0)
            self.assertEqual(w.report()["accepted_events"],0)
