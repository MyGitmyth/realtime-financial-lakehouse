"""A local medallion-style financial event micro-batch pipeline."""
from dataclasses import dataclass,asdict
from datetime import datetime,timezone,timedelta
from pathlib import Path
import hashlib,json,sqlite3
@dataclass(frozen=True)
class BatchStats:
    accepted:int
    duplicates:int
    quarantined:int
    conflicts:int
    late:int
    recomputed_partitions:int

def parse(raw:dict)->dict:
    if not isinstance(raw,dict):raise ValueError("event must be an object")
    required={"event_id","account_id","occurred_at","amount_cents","kind","currency"}
    if set(raw)!=required:raise ValueError("invalid fields")
    for field in ["event_id","account_id"]:
        if not isinstance(raw[field],str) or not 1<=len(raw[field])<=80:raise ValueError("invalid identifier")
    if type(raw["amount_cents"]) is not int or not 0<raw["amount_cents"]<=10**12:raise ValueError("invalid cents")
    if raw["currency"]!="USD" or raw["kind"] not in {"credit","debit"}:raise ValueError("unsupported currency or kind")
    if not isinstance(raw["occurred_at"],str):raise ValueError("invalid timestamp")
    dt=datetime.fromisoformat(raw["occurred_at"].replace("Z","+00:00"))
    if dt.tzinfo is None:raise ValueError("timestamp must include timezone")
    utc=dt.astimezone(timezone.utc)
    return {**raw,"occurred_at":utc.isoformat(),"day":utc.date().isoformat(),"signed_cents":raw["amount_cents"]*(1 if raw["kind"]=="credit" else -1)}

class Pipeline:
    def __init__(self,path:Path):
        self.path=path;path.parent.mkdir(parents=True,exist_ok=True)
        with self.connect() as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS bronze(event_id TEXT PRIMARY KEY,digest TEXT,raw TEXT,received_at TEXT);
            CREATE TABLE IF NOT EXISTS silver(event_id TEXT PRIMARY KEY,account_id TEXT,occurred_at TEXT,day TEXT,signed_cents INTEGER);
            CREATE TABLE IF NOT EXISTS quarantine(id INTEGER PRIMARY KEY,digest TEXT UNIQUE,raw TEXT,reason TEXT);
            CREATE TABLE IF NOT EXISTS gold(day TEXT,account_id TEXT,net_cents INTEGER,event_count INTEGER,PRIMARY KEY(day,account_id));
            CREATE TABLE IF NOT EXISTS batches(id INTEGER PRIMARY KEY,accepted INTEGER,duplicates INTEGER,quarantined INTEGER,conflicts INTEGER,late INTEGER,recomputed_partitions INTEGER);
            """)
    def connect(self):
        db=sqlite3.connect(self.path,timeout=10);db.row_factory=sqlite3.Row;return db
    def _quarantine(self,db,raw,digest,reason):
        return db.execute("INSERT OR IGNORE INTO quarantine(digest,raw,reason) VALUES(?,?,?)",(digest,raw,reason)).rowcount
    def ingest(self,events:list[dict])->BatchStats:
        accepted=duplicates=quarantined=conflicts=late=0
        partitions=set()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            watermark=db.execute("SELECT MAX(occurred_at) FROM silver").fetchone()[0]
            for event in events:
                raw=json.dumps(event,sort_keys=True,separators=(",",":"),allow_nan=False)
                digest=hashlib.sha256(raw.encode()).hexdigest()
                try:clean=parse(event)
                except (ValueError,TypeError,KeyError) as exc:
                    quarantined+=self._quarantine(db,raw,digest,str(exc));continue
                old=db.execute("SELECT digest FROM bronze WHERE event_id=?",(clean["event_id"],)).fetchone()
                if old:
                    if old["digest"]==digest:duplicates+=1
                    else:
                        conflicts+=1;quarantined+=self._quarantine(db,raw,digest,"event_id conflict")
                    continue
                db.execute("INSERT INTO bronze VALUES(?,?,?,?)",(clean["event_id"],digest,raw,datetime.now(timezone.utc).isoformat()))
                db.execute("INSERT INTO silver VALUES(?,?,?,?,?)",(clean["event_id"],clean["account_id"],clean["occurred_at"],clean["day"],clean["signed_cents"]))
                partitions.add((clean["day"],clean["account_id"]))
                accepted+=1
                if watermark and clean["occurred_at"]<watermark:late+=1
            for day,account in sorted(partitions):
                db.execute("""INSERT INTO gold SELECT day,account_id,SUM(signed_cents),COUNT(*) FROM silver
                    WHERE day=? AND account_id=? GROUP BY day,account_id
                    ON CONFLICT(day,account_id) DO UPDATE SET net_cents=excluded.net_cents,event_count=excluded.event_count""",(day,account))
            stats=BatchStats(accepted,duplicates,quarantined,conflicts,late,len(partitions))
            db.execute("INSERT INTO batches(accepted,duplicates,quarantined,conflicts,late,recomputed_partitions) VALUES(?,?,?,?,?,?)",tuple(asdict(stats).values()))
            self._reconcile(db)
            return stats
    @staticmethod
    def _reconcile(db):
        expected=[tuple(r) for r in db.execute("SELECT day,account_id,SUM(signed_cents),COUNT(*) FROM silver GROUP BY day,account_id ORDER BY day,account_id")]
        actual=[tuple(r) for r in db.execute("SELECT * FROM gold ORDER BY day,account_id")]
        if expected!=actual:raise RuntimeError("Gold-to-silver reconciliation failed")
        bronze=db.execute("SELECT COUNT(*) FROM bronze").fetchone()[0]
        silver=db.execute("SELECT COUNT(*) FROM silver").fetchone()[0]
        if bronze!=silver:raise RuntimeError("Bronze-to-silver count reconciliation failed")
        return {"accepted_events":silver,"gold_partitions":len(actual),"net_cents":sum(r[2] for r in actual),"reconciled":True}
    def report(self):
        with self.connect() as db:
            result=self._reconcile(db)
            return {**result,"quarantine_count":db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0],"gold":[dict(r) for r in db.execute("SELECT * FROM gold ORDER BY day,account_id")]}
def generate(n:int)->list[dict]:
    start=datetime(2026,1,1,tzinfo=timezone.utc)
    return [{"event_id":f"event-{i:06d}","account_id":f"account-{i%20:03d}","occurred_at":(start+timedelta(minutes=11*i)).isoformat(),"amount_cents":100+(i*137)%100000,"kind":"debit" if i%5==0 else "credit","currency":"USD"} for i in range(n)]
