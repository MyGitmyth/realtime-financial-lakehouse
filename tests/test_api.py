import unittest,tempfile,os
from pathlib import Path
from unittest.mock import patch
from financial_lakehouse.pipeline import generate
try:
    from fastapi.testclient import TestClient
    from financial_lakehouse.api import app
    HAS_API=True
except ImportError:HAS_API=False
@unittest.skipUnless(HAS_API,"API extra not installed")
class APITests(unittest.TestCase):
    def test_dashboard_scenario(self):
        with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,{"WAREHOUSE_DB":str(Path(d)/"demo.db")}):
            with TestClient(app) as c:
                self.assertIn("Financial event processing",c.get("/").text)
                self.assertEqual(c.post("/scenario",json={"scenario":"initial"}).json()["accepted"],1900)
                self.assertEqual(c.post("/scenario",json={"scenario":"late"}).json()["late"],100)
                self.assertEqual(c.post("/scenario",json={"scenario":"replay"}).json()["duplicates"],2000)
                self.assertEqual(c.post("/scenario",json={"scenario":"quarantine"}).json()["quarantined"],2)
                r=c.get("/report").json()
                self.assertEqual(r["net_cents"],56057000)
                self.assertTrue(r["reconciled"])
                self.assertEqual(r["quarantine_count"],2)
                self.assertIn("day,account_id,net_cents,event_count",c.get("/gold.csv").text)
    def test_export_escapes_formula(self):
        with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,{"WAREHOUSE_DB":str(Path(d)/"demo.db")}):
            with TestClient(app) as c:
                event={**generate(1)[0],"account_id":"=1+1"}
                self.assertEqual(c.post("/ingest",json={"events":[event]}).json()["accepted"],1)
                self.assertIn("'=1+1",c.get("/gold.csv").text)
                self.assertEqual(c.post("/ingest",json={"events":[]}).status_code,422)
