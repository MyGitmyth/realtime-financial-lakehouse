"""Optional Kafka transport and independent Spark reconciliation for the local pipeline."""
from dataclasses import asdict
from pathlib import Path
import hashlib
import json
import time
from .pipeline import Pipeline, generate

def publish(bootstrap, topic, events):
    from confluent_kafka import Producer
    producer=Producer({"bootstrap.servers":bootstrap,"enable.idempotence":True,"message.timeout.ms":30000})
    delivered=[]; errors=[]
    def callback(error,message):
        if error: errors.append(str(error))
        else: delivered.append(message.offset())
    for event in events:
        payload=json.dumps(event,allow_nan=False).encode()
        producer.produce(topic,value=payload,on_delivery=callback)
        producer.poll(0)
    pending=producer.flush(35)
    if errors or pending or len(delivered)!=len(events):
        raise RuntimeError(f"Kafka delivery incomplete: {len(delivered)}/{len(events)}; {errors[:2]}")
    return len(delivered)

def decode(value):
    def reject_constant(_): raise ValueError("Nonfinite JSON")
    try: return json.loads(value,parse_constant=reject_constant)
    except (ValueError,UnicodeError,TypeError):
        return {"invalid_transport_sha256":hashlib.sha256(value or b"").hexdigest()}

def consume(bootstrap,topic,group,db_path,max_messages,batch_size=100,timeout=60):
    """Commit Kafka offsets only after SQLite commits. Replays are intentionally safe."""
    from confluent_kafka import Consumer
    if not 1<=batch_size<=5000 or not 1<=max_messages<=100000:
        raise ValueError("Batch or message limit out of bounds")
    consumer=Consumer({"bootstrap.servers":bootstrap,"group.id":group,"auto.offset.reset":"earliest",
        "enable.auto.commit":False,"enable.auto.offset.store":False})
    pipeline=Pipeline(Path(db_path))
    received=0; reports=[]; deadline=time.monotonic()+timeout
    try:
        consumer.subscribe([topic])
        while received<max_messages and time.monotonic()<deadline:
            messages=consumer.consume(min(batch_size,max_messages-received),timeout=min(2,max(0,deadline-time.monotonic())))
            if not messages: continue
            if any(m.error() for m in messages): raise RuntimeError("Kafka consumption error")
            # The pipeline validates even non-object payloads and quarantines malformed records.
            stats=pipeline.ingest([decode(m.value()) for m in messages])
            reports.append(asdict(stats))
            last={}
            for m in messages: last[(m.topic(),m.partition())]=m
            for m in last.values():
                offsets=consumer.commit(message=m,asynchronous=False)
                if any(o.error for o in offsets): raise RuntimeError("Kafka offset commit failed; replay is safe")
            received+=len(messages)
    finally:
        consumer.close()
    if received!=max_messages: raise TimeoutError(f"Consumed {received}/{max_messages} records before deadline")
    return {"received":received,"batches":reports}

def spark_reconcile(db_path):
    from pyspark.sql import SparkSession, functions as F, types as T
    pipeline=Pipeline(Path(db_path))
    with pipeline.connect() as conn:
        conn.execute("BEGIN")
        silver=[tuple(r) for r in conn.execute("SELECT day,account_id,signed_cents FROM silver")]
        gold=[tuple(r) for r in conn.execute("SELECT day,account_id,net_cents,event_count FROM gold ORDER BY day,account_id")]
    spark=SparkSession.builder.master("local[2]").appName("financial-lakehouse-reconciliation").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate()
    try:
        schema=T.StructType([T.StructField("day",T.StringType(),False),T.StructField("account_id",T.StringType(),False),T.StructField("signed_cents",T.LongType(),False)])
        df=spark.createDataFrame(silver,schema)
        actual=[tuple(r) for r in df.groupBy("day","account_id").agg(F.sum("signed_cents").alias("net_cents"),F.count("*").alias("event_count")).orderBy("day","account_id").collect()]
        if actual!=gold: raise RuntimeError("Spark independently detected Gold mismatch")
        return {"spark_version":spark.version,"silver_rows":len(silver),"gold_partitions":len(gold),"reconciled":True}
    finally:
        spark.stop()

def main():
    import argparse, uuid, tempfile
    from confluent_kafka.admin import AdminClient, NewTopic
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap",default="localhost:9092")
    parser.add_argument("--db",type=Path,default=Path(".cache/kafka-demo.sqlite"))
    args=parser.parse_args()
    if args.db.exists(): raise SystemExit("Use a fresh demo database.")
    topic="portfolio-"+uuid.uuid4().hex
    admin=AdminClient({"bootstrap.servers":args.bootstrap})
    admin.create_topics([NewTopic(topic,num_partitions=1,replication_factor=1)],request_timeout=60)[topic].result(65)
    events=generate(100)
    first=events[10:]
    late=events[:10]
    all_batches=[]
    group="portfolio-"+uuid.uuid4().hex
    for batch in (first,late,events,[{**events[10],"amount_cents":999999},{"bad":True}]):
        published=publish(args.bootstrap,topic,batch)
        result=consume(args.bootstrap,topic,group,args.db,published,batch_size=50)
        all_batches+=result["batches"]
    report=Pipeline(args.db).report()
    assert report["accepted_events"]==100 and report["quarantine_count"]==2
    assert sum(x["duplicates"] for x in all_batches)==100
    assert sum(x["late"] for x in all_batches)==10
    assert sum(x["conflicts"] for x in all_batches)==1
    print(json.dumps({"kafka_delivered":202,"pipeline":{k:v for k,v in report.items() if k!="gold"},"batches":all_batches,"spark":spark_reconcile(args.db)},indent=2))
if __name__=="__main__": main()
