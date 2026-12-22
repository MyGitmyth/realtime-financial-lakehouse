"""Bounded synthetic event ingestion, reconciliation, and CSV export."""
from dataclasses import asdict
from pathlib import Path
from importlib.resources import files
import csv
import io
import os
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, Response
from pydantic import BaseModel, Field
from typing import Literal, Any
from .pipeline import Pipeline, generate

app = FastAPI(title="Financial Lakehouse", version="0.2.0")
def service(): return Pipeline(Path(os.getenv("WAREHOUSE_DB",".cache/warehouse.sqlite3")))
class Batch(BaseModel):
    events: list[Any] = Field(min_length=1,max_length=5000)
class Scenario(BaseModel):
    scenario: Literal["initial","late","replay","quarantine"]
@app.get("/",response_class=HTMLResponse,include_in_schema=False)
def home(): return files("financial_lakehouse").joinpath("demo.html").read_text(encoding="utf-8")
@app.get("/health")
def health(): return {"status":"ok","storage":"SQLite","mode":"synthetic micro-batch"}
@app.get("/report")
def report():
    w=service()
    result=w.report()
    with w.connect() as db:
        batches=[dict(r) for r in db.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 20")]
        quarantine=[dict(r) for r in db.execute("SELECT id,reason FROM quarantine ORDER BY id DESC LIMIT 20")]
    totals={}
    for row in result["gold"]:
        d=totals.setdefault(row["day"],{"day":row["day"],"net_cents":0,"event_count":0})
        d["net_cents"]+=row["net_cents"];d["event_count"]+=row["event_count"]
    return {**result,"gold":result["gold"][:100],"daily":list(totals.values()),"batches":batches,"quarantine":quarantine}
@app.post("/ingest")
def ingest(body:Batch):
    try:return asdict(service().ingest(body.events))
    except (ValueError, TypeError) as e:raise HTTPException(400,"Batch contains non-JSON-compatible values.") from e
@app.post("/scenario")
def scenario(body:Scenario):
    events=generate(2000)
    batches={"initial":events[100:],"late":events[:100],"replay":events,"quarantine":[{**events[100],"amount_cents":999999},{"event_id":"malformed"}]}
    return asdict(service().ingest(batches[body.scenario]))
@app.get("/gold.csv")
def export():
    rows=service().report()["gold"]
    stream=io.StringIO(newline="")
    writer=csv.DictWriter(stream,fieldnames=["day","account_id","net_cents","event_count"]);writer.writeheader()
    # Protect spreadsheet consumers from formula injection in user-supplied account IDs.
    for row in rows:
        row=dict(row)
        if row["account_id"].lstrip().startswith(("=","+","-","@")) or row["account_id"].startswith(("\t","\r","\n")):
            row["account_id"]="'"+row["account_id"]
        writer.writerow(row)
    return Response(stream.getvalue(),media_type="text/csv",headers={"Content-Disposition":"attachment; filename=gold.csv"})
