import json,tempfile,time
from pathlib import Path
from dataclasses import asdict
from financial_lakehouse.pipeline import Pipeline,generate
with tempfile.TemporaryDirectory() as d:
    w=Pipeline(Path(d)/"db.sqlite3");e=generate(2000);t=time.perf_counter()
    first=w.ingest(e[100:]);late=w.ingest(e[:100]);replay=w.ingest(e);report=w.report()
    assert report["accepted_events"]==2000 and report["reconciled"] and late.late==100 and replay.duplicates==2000
    print(json.dumps({"first_batch":asdict(first),"late_batch":asdict(late),"replay":asdict(replay),"accepted_events":report["accepted_events"],"reconciled":report["reconciled"],"net_cents":report["net_cents"],"elapsed_seconds":round(time.perf_counter()-t,4)},indent=2))
