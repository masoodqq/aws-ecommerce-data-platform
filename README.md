# E-Commerce Real-Time & Batch Data Platform on AWS

A production-style data engineering project that ingests e-commerce events through **two streaming paths** (Kinesis and Kafka/MSK) and processes them through **two batch engines** (Glue and EMR), landing everything in an S3 lakehouse queryable with Athena.

## Architecture

![Architecture](docs/architecture.png)

<details>
<summary>Mermaid source (renders inline on GitHub)</summary>

```mermaid
flowchart LR
    subgraph Sources
        CG[Clickstream generator]
        OG[Order service generator]
    end

    subgraph Streaming
        CG -->|PutRecords| KDS[Kinesis Data Streams]
        KDS --> FH[Firehose] -->|gzip JSON| RAW[(S3 raw / bronze)]
        KDS --> L[Lambda anomaly detector] --> SNS[SNS alerts]
        OG -->|IAM auth| MSK[MSK Serverless orders.v1]
        MSK --> SSS[Spark Structured Streaming on EMR] -->|Parquet| CUR[(S3 curated / silver)]
    end

    subgraph Batch["Nightly batch (Step Functions)"]
        RAW --> CRAWL[Glue Crawler] --> GLUE[Glue ETL raw→curated] --> CUR
        CUR --> EMR[Transient EMR daily aggregations] -->|Parquet| GOLD[(S3 analytics / gold)]
    end

    GOLD --> ATHENA[Athena] --> BI[QuickSight / BI]
```

</details>

> The AWS-icon diagram above is generated from `docs/architecture_diagram.py` (the [`diagrams`](https://diagrams.mingrammer.com/) library). Regenerate with `python docs/architecture_diagram.py`.

## What this demonstrates

| Skill | Where |
|---|---|
| Streaming ingestion (Kinesis) | `streaming/kinesis/producer.py` — PutRecords batching, partition keys, throttle retry with backoff |
| Real-time processing (Lambda) | `streaming/kinesis/lambda_consumer.py` — event source mapping, bisect-on-error, SQS DLQ |
| Streaming ingestion (Kafka/MSK) | `streaming/kafka/producer.py` — MSK Serverless with IAM auth, keyed ordering, acks=all |
| Stream processing (Spark) | `streaming/kafka/spark_streaming_consumer.py` — Structured Streaming, watermarks, dedup, exactly-once checkpointing |
| Batch ETL (Glue) | `batch/glue_raw_to_curated.py` — job bookmarks (incremental), validation + quarantine, catalog writes |
| Batch analytics (EMR) | `batch/emr_daily_aggregations.py` — funnel/revenue aggregations, dynamic partition overwrite |
| Orchestration | `orchestration/step_function.json` — crawler → Glue → transient EMR, retries, SNS failure alerts |
| Lakehouse design | Medallion layout: `raw/` → `curated/` → `analytics/`, partitioned Parquet, lifecycle tiering to IA/Glacier |
| Data quality | Glue DQ ruleset (`terraform/batch.tf`) + quarantine path for invalid records |
| SQL analytics | `sql/athena_queries.sql` — partition projection DDL, window functions, funnel queries |
| IaC | `terraform/` — full stack with least-privilege IAM per service |
| Testing | `tests/test_transformations.py` — transforms are pure functions, unit-tested with local Spark |

## Design decisions

**Two streaming technologies, deliberately.** Kinesis handles the high-volume, fire-and-forget clickstream — it's serverless, cheap per shard, and Firehose gives a zero-code path to S3. MSK/Kafka handles transactional order events where keyed ordering, consumer groups, and replay semantics matter, and mirrors the open-source stacks most companies run.

**Lambda vs. Spark for stream consumption.** Lambda suits the per-record, low-latency anomaly path (no cluster to manage, scales with shards). Spark Structured Streaming suits the stateful path — watermark-based dedup and micro-batch Parquet writes need a real engine.

**Glue vs. EMR for batch.** Glue's job bookmarks make the incremental raw→curated hop nearly free to operate. The gold-layer job runs on a *transient* EMR cluster launched by Step Functions — it terminates after the step, so you pay only for the run, and the same cluster pattern hosts the streaming consumer.

**Bronze is immutable and replayable.** Firehose writes raw gzip JSON untouched. Any downstream bug can be fixed by reprocessing bronze — bookmarks reset, curated is rebuilt.

## Repository layout

```
├── terraform/                  # All infrastructure (S3, Kinesis, MSK, Glue, EMR, SFN, IAM)
├── data_generator/             # Synthetic clickstream + order event generator
├── streaming/
│   ├── kinesis/                # Producer + Lambda anomaly consumer
│   └── kafka/                  # MSK producer + Spark Structured Streaming consumer
├── batch/
│   ├── glue_raw_to_curated.py  # Bronze → silver (Glue)
│   └── emr_daily_aggregations.py  # Silver → gold (EMR)
├── orchestration/              # Step Functions definition (nightly pipeline)
├── sql/                        # Athena DDL + analytics queries
└── tests/                      # Local PySpark unit tests
```

## Quickstart

```bash
# 1. Install local deps
pip install -r requirements.txt

# 2. Run unit tests (no AWS needed)
pytest tests/ -v

# 3. Generate sample data locally (no AWS needed)
cd data_generator && python generate_events.py --count 5000 --kind clickstream

# 4. Deploy infrastructure
cd terraform
terraform init && terraform apply

# 5. Start producing
python streaming/kinesis/producer.py --stream $(terraform output -raw kinesis_stream_name) --rate 50
python streaming/kafka/producer.py --bootstrap <msk-bootstrap-endpoint> --rate 10

# 6. Trigger the batch pipeline manually (also runs nightly at 02:00 UTC)
aws stepfunctions start-execution --state-machine-arn $(terraform output -raw state_machine_arn)

# 7. Query gold tables in Athena
# See sql/athena_queries.sql
```

## Cost notes

Dev-sized footprint: 2 Kinesis shards (~$22/mo), MSK Serverless (pay per GB), transient EMR (~$0.90/run for 3× m5.xlarge for 30 min), Glue G.1X × 4 (~$1.80/run). Tear down with `terraform destroy` when not demoing. The generators, transforms, and tests all run locally with zero AWS cost.

## Possible extensions

Apache Iceberg table format for ACID upserts on the silver layer; Kinesis Data Analytics (Flink) for windowed real-time aggregations; dbt on Athena for the gold layer; Great Expectations for richer data quality; CI with GitHub Actions running pytest + `terraform validate`.
