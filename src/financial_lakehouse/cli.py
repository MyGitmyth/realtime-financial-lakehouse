import argparse,json
from pathlib import Path
from dataclasses import asdict
from .pipeline import Pipeline,generate
def main():
    p=argparse.ArgumentParser();p.add_argument("--db",type=Path,default=Path(".cache/warehouse.sqlite3"))
    sub=p.add_subparsers(dest="command",required=True);g=sub.add_parser("generate");g.add_argument("--events",type=int,default=1000);g.add_argument("--batch-size",type=int,default=100)
    f=sub.add_parser("ingest");f.add_argument("file",type=Path);sub.add_parser("report")
    a=p.parse_args();w=Pipeline(a.db)
    if a.command=="generate":
        if not 1<=a.events<=100000 or not 1<=a.batch_size<=10000:p.error("bounded events and batch size required")
        events=generate(a.events);print(json.dumps([asdict(w.ingest(events[i:i+a.batch_size])) for i in range(0,len(events),a.batch_size)],indent=2))
    elif a.command=="ingest":
        with a.file.open() as file: print(json.dumps(asdict(w.ingest([json.loads(line) for line in file if line.strip()])),indent=2))
    else:print(json.dumps(w.report(),indent=2))
if __name__=="__main__":main()
