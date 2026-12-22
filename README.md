# Dataflow Streaming Pipeline (Pub/Sub → BigQuery)

A compact Apache Beam pipeline showing the streaming pattern I run in production: Pub/Sub in, validated events into BigQuery, and — the part people skip — a dead-letter path so one malformed message never stalls the stream or vanishes silently.

> Portfolio example: original code with sample event shapes, inspired by production streaming work (Pub/Sub → Dataflow → BigQuery). No proprietary code or data.

## What it does

```
Pub/Sub topic ──► Parse + validate ──► good events ──► BigQuery (events)
                        │
                        └──► bad events ──► BigQuery (events_dead_letter)
```

- **Validation at the edge.** Every message is parsed and checked for required fields and sane types. Failures go to a dead-letter table with the raw payload and the reason, so they can be replayed after a fix instead of being lost.
- **Event-time windowing.** Events are windowed on their own timestamp (with allowed lateness), not arrival time — late data lands in the window it belongs to.
- **Idempotent writes.** Each event carries an `event_id`; downstream dedup keys on it, so Pub/Sub redelivery doesn't double-count.

## Run it locally (no cloud needed)

The parsing/validation logic is plain Python and unit-tested:

```bash
python3 -m pytest tests/ -q
```

## Run it on Dataflow

```bash
pip install -r requirements.txt

python3 pipeline.py \
  --runner DataflowRunner \
  --project my-project \
  --region us-central1 \
  --input_subscription projects/my-project/subscriptions/events-sub \
  --output_table my-project:warehouse.events \
  --dead_letter_table my-project:warehouse.events_dead_letter \
  --temp_location gs://my-bucket/temp
```

## Design notes

- **Dead-letter first, not last.** Decide where bad data goes before launch; retrofitting it after the first poison message is how streams die at 2 a.m.
- **Schema checks are cheap; silent corruption is not.** A missing `event_id` rejected at ingestion costs one dead-letter row. The same event accepted costs a reconciliation investigation.
- **Windowing on event time** with `allowed_lateness` sized to your real late-arrival profile, plus a late-data side output if the business needs to see stragglers separately.

## License

MIT
