# Financial Event Lakehouse — Local Micro-Batch Prototype

![CI](https://github.com/MyGitmyth/realtime-financial-lakehouse/actions/workflows/ci.yml/badge.svg)

An event-driven financial data engineering demo using a local SQLite implementation of bronze/silver/gold layers. It emphasizes reproducible ingestion, idempotency, late-arriving events, data quality, integer money, incremental aggregate refresh and reconciliation.

```mermaid
flowchart LR
  E[Synthetic JSONL events] --> V[Validate + deduplicate]
  V --> B[(Bronze: accepted raw events)]
  V --> X[(Quarantine)]
  B --> S[(Silver: normalized UTC events)]
  S --> G[(Gold: affected daily account partitions)]
  G --> R[Reconcile counts and net cents]
```

## Run locally

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
realtime-financial-lakehouse generate --events 2000 --batch-size 100
realtime-financial-lakehouse report
# Re-run generation to verify idempotent replay.
realtime-financial-lakehouse generate --events 2000 --batch-size 100
```

For external synthetic JSONL files, use `realtime-financial-lakehouse ingest events.jsonl`. Each event contains event_id, account_id, occurred_at (timezone required), amount_cents (positive integer), kind (credit/debit), and currency (USD).

## Validation

```bash
python -m unittest discover -s tests -v
python evaluation/run.py
```

The included scenario ingests 1,900 events, accepts 100 late events, replays all 2,000 IDs, and reconciles silver/gold. The replay adds zero events. Net signed amount is 56,057,000 cents across the synthetic corpus. Timing is local diagnostic only, not a production throughput claim.

## Engineering decisions

- Stable event IDs and canonical payload fingerprints distinguish replay from conflicts.
- Invalid records and conflicting event IDs enter a deduplicated quarantine.
- UTC dates define aggregate partitions; late events trigger affected partition recomputation rather than being silently discarded.
- Transactions atomically apply each micro-batch and enforce count and aggregate reconciliation.
- Monetary amounts remain integer cents.

## Limitations

This is a **local micro-batch simulation**, not deployed Kafka, Spark, Airflow or a distributed lakehouse. Accepted raw events are retained in bronze; invalid/conflicting records are in quarantine. No concurrent stream ingestion, durable broker, external warehouse, regulatory controls, multi-currency accounting, or distributed exactly-once guarantee is claimed. See [design notes](docs/design.md).
