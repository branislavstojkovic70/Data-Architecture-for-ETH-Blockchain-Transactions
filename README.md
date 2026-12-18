# EtherFlow

**A containerized big-data platform for Ethereum on-chain activity and the live ETH market.**
EtherFlow ingests historical Ethereum transactions and a real-time Binance trade stream into an HDFS lakehouse
(raw → transformed → curated), processes both with Apache Spark, and serves the results through Elasticsearch and Kibana.
The whole system runs locally with one `docker compose` file.

![Architecture](docs/architecture.png)

> University project for *Architecture of Big Data Systems* (ASVSP), Faculty of Technical Sciences, Novi Sad.
> Status: **KT2 (architecture and data ingestion) complete** · KT3 (analytics and dashboards) in progress.

## Contents

- [What it does](#what-it-does)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Getting started](#getting-started)
- [Loading data](#loading-data)
- [Services, profiles and ports](#services-profiles-and-ports)
- [Configuration](#configuration)
- [Data lake layout](#data-lake-layout)
- [Repository structure](#repository-structure)
- [Navigating the code](#navigating-the-code)
- [Operations and troubleshooting](#operations-and-troubleshooting)
- [Roadmap](#roadmap)
- [Documentation](#documentation)
- [Author and license](#author-and-license)

## What it does

EtherFlow answers questions for two user personas:

- **A DeFi trader**: when is gas cheapest, how large a priority fee lands a transaction early in a block, when the market turns volatile.
- **A risk and compliance analyst at an exchange**: who moves most of the volume, which addresses behave like bots, where users lose money on failed transactions, whether a price spike looks like manipulation.

It combines two independent sources:

| | Historical (batch) | Real time (stream) |
|---|---|---|
| Source | Ethereum mainnet via JSON-RPC | Binance public WebSocket (no API key) |
| Collected by | `ethcsv`, a Go extractor (`eth_getBlockByNumber` + `eth_getBlockReceipts`) | Python producer → Kafka |
| Shape | CSV, 24 columns, one row per transaction | JSON events: `ethusdt@trade`, `ethusdt@bookTicker` |
| Volume | 2.15 GB seed (5,378,938 transactions), ~0.75 GB per day of chain | ~22 trades/s, order book throttled to ~1/s |

What is implemented today:

- **Batch lane**: an Airflow DAG extracts a block range, copies the CSV byte-for-byte into the raw zone, transforms it into a Delta table (idempotent `MERGE` on `tx_hash`) and runs a quality gate.
- **Stream lane**: one Spark Structured Streaming app archives both Kafka topics into append-only Delta tables, builds typed tables from that archive, and writes 1-minute price candles to Elasticsearch.
- **Not yet**: the 12 analytical batch queries, 5 windowed/joined stream processors and Kibana dashboards (see [Roadmap](#roadmap)).

## Architecture

| Layer | Component | Role |
|---|---|---|
| Ingestion | Go extractor, Python producer | Pull blocks + receipts from an RPC node; push Binance events to Kafka |
| Messaging | Apache Kafka (KRaft) | Buffer and replay log for the stream (72 h retention) |
| Storage | HDFS + Delta Lake | Medallion data lake: raw (immutable), transformed (cleaned), curated (results) |
| Processing | Apache Spark | Batch (Spark SQL) and Structured Streaming on one standalone cluster |
| Serving | Elasticsearch + Kibana | Indexed results and dashboards |
| Orchestration | Apache Airflow | Schedules and retries the batch pipeline |

**Batch:** Airflow → `ethcsv` → `data/landing` → `01_ingest_raw` → **raw** → `02_transform` → **transformed** (Delta) → `03_quality`.
Spark jobs are launched with `docker exec spark-master spark-submit …`, so the driver always runs inside the Spark image.

**Stream:** Binance → producer → Kafka → `stream_app` → **raw** archive (append-only Delta) → **transformed** trades and order book; Kafka → 1-minute candles → Elasticsearch index `stream-trades-1m` → Kibana.

Design rationale, alternatives considered and the decision log are in [`docs/design-session.md`](docs/design-session.md).

## Tech stack

All versions are pinned in [`.env.example`](.env.example) and the Dockerfiles. Every image runs natively on `amd64` and `arm64`.

| Component | Version | Image |
|---|---|---|
| Hadoop HDFS | 3.5.0 (1 NameNode, 2 DataNodes, replication 2) | own image, [`hadoop/`](hadoop/) |
| Apache Spark | 4.1.4 (Scala 2.13, Java 17, Python 3.10), master + 2 workers | own image on `apache/spark`, [`spark/`](spark/) |
| Delta Lake | 4.5.0 (`delta-spark_4.1_2.13`) | baked into the Spark image |
| Spark connectors | `spark-sql-kafka-0-10_2.13:4.1.4`, `elasticsearch-spark-41_2.13:9.6.0` | resolved at build time (jobs run offline) |
| Apache Kafka | 4.4.0, KRaft, single broker | `apache/kafka` |
| Elasticsearch, Kibana | 9.6.0 | official Elastic images |
| Apache Airflow | 3.4.1 (LocalExecutor, PostgreSQL 17) | own image on `apache/airflow`, [`airflow/`](airflow/) |
| Extractor | Go 1.27 | multi-stage → `scratch`, [`extractor/`](extractor/) |
| Producer | Python 3.12, `confluent-kafka`, `websockets` | [`producer/`](producer/) |
| Kafka UI | kafbat v1.5.1 | `kafbat/kafka-ui` |

## Getting started

### Prerequisites

- Docker with Compose v2 (`docker compose version`).
- **Memory: 12 GB or more for Docker** to run every profile at once; 16 GB is comfortable. With about 8 GB, run the batch and stream lanes one at a time (see [Operations](#operations-and-troubleshooting)).
- About 25 GB of free disk (images ~14 GB, plus lake data).

### Quick start

```bash
git clone https://github.com/branislavstojkovic70/Data-Architecture-for-ETH-Blockchain-Transactions.git
cd Data-Architecture-for-ETH-Blockchain-Transactions

cp .env.example .env    # then set your own AIRFLOW_DB_PASSWORD, AIRFLOW_JWT_SECRET and AIRFLOW_FERNET_KEY
docker compose --profile stream --profile batch --profile tools build

docker compose up -d                      # core: HDFS, Spark, Elasticsearch, Kibana
docker compose --profile stream up -d     # + Kafka, producer, streaming app
docker compose --profile batch up -d      # + Airflow
```

### Verify it works

```bash
docker compose --profile stream --profile batch ps                 # everything healthy; *-init services "Exited (0)"
docker compose exec namenode hdfs dfs -ls -R /lake                  # raw / transformed / curated zones exist
curl -s localhost:9200/stream-trades-1m/_count                      # candles arrive ~2 min after the stream starts
```

Then open the UIs: HDFS http://localhost:9870, Spark http://localhost:8088, Airflow http://localhost:8080, Kibana http://localhost:5601.

## Loading data

Batch loading is done by the Airflow DAG **`eth_batch_pipeline`**:

```
compute_range → extract_eth → ingest_raw → save_last_block → transform → quality_check
                                           save_last_block → cleanup_landing
```

The DAG starts **paused**. Unpause it in the Airflow UI or with
`docker compose --profile batch exec airflow-apiserver airflow dags unpause eth_batch_pipeline`.
Once unpaused it also runs daily at 02:00 UTC.

| Parameter | Default | Meaning |
|---|---|---|
| `mode` | `incremental` | `incremental` extracts new blocks; `seed` ingests an existing file from `data/landing` |
| `max_blocks` | `7200` | Block cap per run (≈ 1 day, ≈ 0.75 GB). Use `50` for a quick demo |
| `seed_file` | | `seed` only: a file in `data/landing` named `eth_<start>_<end>.csv` |
| `workers`, `batch` | `4`, `10` | Extractor parallelism (`ethcsv -workers`, `-batch`) |
| `keep_landing` | `false` | Keep the landing CSV after it is copied to the raw zone |

**Demo run** (50 blocks, under a minute end to end):

```bash
docker compose --profile batch exec airflow-apiserver airflow dags trigger eth_batch_pipeline \
  --conf '{"mode": "incremental", "max_blocks": 50}'
```

**Seed from an existing CSV** produced by `ethcsv` (the 2 GB dataset is not stored in git):

```bash
cp /path/to/eth_transactions.csv data/landing/eth_26501576_26521965.csv   # name = block range in the file
docker compose --profile batch exec airflow-apiserver airflow dags trigger eth_batch_pipeline \
  --conf '{"mode": "seed", "seed_file": "eth_26501576_26521965.csv"}'
```

How incremental runs pick their range:
- **Start:** the next block after the watermark, i.e. the higher of the Airflow Variable `eth_last_block` and the highest block found in the raw zone's file names.
- **Size and end:** at most `max_blocks` blocks, ending at the chain's **finalized** block.
- **Empty lake:** a scheduled run on an empty lake is skipped; a manual run starts from the newest `max_blocks` blocks.

**Stream** loading needs no trigger: `docker compose --profile stream up -d` starts the producer and `stream-app`. To browse the candles in Kibana, create the data view once:

```bash
curl -X POST localhost:5601/api/data_views/data_view -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"data_view":{"id":"stream-trades-1m","title":"stream-trades-1m","name":"stream-trades-1m","timeFieldName":"window_start"},"override":true}'
```

**Run a Spark job or the extractor by hand:**

```bash
# rebuild the transformed table from the raw zone
docker exec spark-master /opt/spark/bin/spark-submit --py-files /opt/etherflow/jobs/common.py \
  /opt/etherflow/jobs/batch/02_transform.py --rebuild

# extract a block range into data/landing (walks downward from -end to -start)
docker compose run --rm extractor -start 26501636 -end 26501645 -size-mb 1048576 \
  -out /data/landing/eth_26501636_26501645.csv
```

## Services, profiles and ports

| Profile | Services |
|---|---|
| core (no flag) | `namenode`, `datanode1`, `datanode2`, `hdfs-init`, `spark-master`, `spark-worker1`, `spark-worker2`, `elasticsearch`, `kibana` |
| `stream` | `kafka`, `kafka-init`, `producer`, `stream-app` |
| `batch` | `airflow-db`, `airflow-init`, `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` |
| `tools` | `extractor` (on demand), `kafka-ui` (use together with `--profile stream`) |

All ports are bound to `127.0.0.1` only.

| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark master | http://localhost:8088 (`SPARK_UI_PORT`) |
| Spark UI of a running batch job | http://localhost:4040 |
| Spark UI of the streaming app | http://localhost:4041 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |
| Airflow | http://localhost:8080 (local setup, no login) |
| Kafka UI | http://localhost:8085 |
| Kafka from the host | `localhost:9094` |

## Configuration

Everything is configured through `.env` (copied from [`.env.example`](.env.example), git-ignored).

| Variable | Default | Purpose |
|---|---|---|
| `HADOOP_VERSION`, `SPARK_VERSION`, `KAFKA_VERSION`, `ELASTIC_VERSION`, `AIRFLOW_VERSION`, `POSTGRES_VERSION`, `KAFKA_UI_VERSION` | pinned | Image versions |
| `ETH_RPC_URL` | `https://ethereum-rpc.publicnode.com` | Ethereum JSON-RPC endpoint (any provider supporting `eth_getBlockReceipts`) |
| `BINANCE_WS_URL` | `wss://data-stream.binance.vision/stream?...` | Binance combined stream |
| `BOOK_MIN_INTERVAL_MS` | `1000` | Order-book snapshot throttle in the producer |
| `KAFKA_CLUSTER_ID` | generated id | KRaft cluster id |
| `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY` | `2`, `2g` | Resources per Spark worker |
| `BATCH_CORES_MAX` | `2` | Core cap for batch jobs (leaves room for the stream app; use `4` for a backfill with the stream stopped) |
| `ES_HEAP` | `1g` | Elasticsearch JVM heap |
| `SPARK_UI_PORT` | `8088` | Host port of the Spark master UI |
| `AIRFLOW_UID`, `AIRFLOW_DB_PASSWORD`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_FERNET_KEY` | | Airflow user and secrets (replace the examples) |

## Data lake layout

| Zone | Paths on `hdfs://namenode:8020` | Format | Partitioned by |
|---|---|---|---|
| Raw (bronze) | `/lake/raw/ethereum/transactions`, `/lake/raw/binance/{trades,book}` | original CSV + manifest; append-only Delta with the original JSON | `ingest_date`, `date` |
| Transformed (silver) | `/lake/transformed/ethereum/transactions`, `/lake/transformed/binance/{trades,book}` | Delta (zstd) | `day` |
| Curated (gold) | `/lake/curated/...` | Delta | KT3 |
| Checkpoints | `/checkpoints/stream/<query>_v1` | Structured Streaming state | |

Guarantees:
- **Raw is never modified.** Everything downstream can be rebuilt from it.
- **Transformed is idempotent.** It uses an insert-only `MERGE` plus `CHECK` constraints.
- **Time travel:** Delta keeps old versions for 30 days.
- **Small files:** the streaming app compacts closed days once an hour.

Full schemas and rules: [`docs/data-lake.md`](docs/data-lake.md).

## Repository structure

```
.
├── compose.yaml                 all services, profiles, healthchecks and volumes
├── .env.example                 pinned versions, resources, ports, secrets (copy to .env)
├── hadoop/                      HDFS image: Dockerfile, entrypoint.sh, core-site.xml, hdfs-site.xml
├── spark/
│   ├── Dockerfile               Spark 4.1.4 + Delta + Kafka/Elasticsearch connectors
│   ├── conf/                    spark-defaults.conf, log4j2.properties
│   └── jobs/
│       ├── common.py            lake paths, 24-column raw schema, batch SparkSession defaults
│       ├── batch/               01_ingest_raw.py, 02_transform.py, 03_quality.py
│       └── stream/              stream_app.py, fairscheduler.xml
├── airflow/
│   ├── Dockerfile               Airflow 3.4.1 + docker CLI + ethcsv
│   └── dags/                    eth_batch_pipeline.py
├── extractor/                   ethcsv: Go JSON-RPC → CSV extractor (main.go, Dockerfile)
├── producer/                    Binance WebSocket → Kafka (producer.py, Dockerfile)
├── data/landing/                landing directory for extracted CSVs (git-ignored)
├── docs/                        architecture, data lake, design session, demo runbook
├── EtherFlow.pdf                KT1 presentation (personas and questions)
└── ASVSP - Tehnička specifikacija (2).pdf   course specification
```

## Navigating the code

Suggested reading order for a first walkthrough:

1. **[`compose.yaml`](compose.yaml)**: the map of the system. Each service is one component; the `x-*` anchors hold settings shared by the Hadoop, Spark and Airflow services.
2. **[`spark/jobs/common.py`](spark/jobs/common.py)**: the lake paths and the 24-column raw schema every batch job relies on.
3. **Batch lane**, in pipeline order:
   - [`extractor/main.go`](extractor/main.go): how a CSV is produced.
   - [`01_ingest_raw.py`](spark/jobs/batch/01_ingest_raw.py): byte copy into raw, plus a manifest.
   - [`02_transform.py`](spark/jobs/batch/02_transform.py): derived columns, Delta `MERGE`, constraints.
   - [`03_quality.py`](spark/jobs/batch/03_quality.py): checks that fail the run.
4. **[`airflow/dags/eth_batch_pipeline.py`](airflow/dags/eth_batch_pipeline.py)**: how the batch lane is chained, how block ranges and the watermark work, and how Spark is invoked.
5. **Stream lane**:
   - [`producer/producer.py`](producer/producer.py): WebSocket to Kafka.
   - [`spark/jobs/stream/stream_app.py`](spark/jobs/stream/stream_app.py): five queries (archive, parse, candles), the Elasticsearch sink and hourly compaction.
6. **Images and configuration**: the Dockerfiles in [`hadoop/`](hadoop/), [`spark/`](spark/) and [`airflow/`](airflow/), and [`spark/conf/spark-defaults.conf`](spark/conf/spark-defaults.conf).

Conventions:
- Batch jobs are plain PySpark scripts that share `common.py` via `--py-files`.
- Every job is safe to re-run.
- Spark settings live in `spark-defaults.conf`, not in individual jobs.
- Git history follows [Conventional Commits](https://www.conventionalcommits.org/) in the order the system was built, so `git log --reverse` is a guided tour.

## Operations and troubleshooting

| Task | Command |
|---|---|
| Stop everything, keep data | `docker compose --profile stream --profile batch --profile tools stop` |
| Remove containers **and all data** | `docker compose --profile stream --profile batch --profile tools down -v` |
| Follow a service's logs | `docker compose logs -f stream-app` |
| Inspect HDFS | `docker compose exec namenode hdfs dfsadmin -report` |
| List Kafka topics | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list` |

| Symptom | Cause | Fix |
|---|---|---|
| A container exits with `137` / `OOMKilled` (often Elasticsearch) | Not enough Docker memory | Give Docker ≥ 12 GB, or run one lane at a time; with ~8 GB run Kibana with only one lane and avoid extra `spark-submit` while `stream` runs |
| Batch job waits for resources | Stream app holds the other cores | Keep `BATCH_CORES_MAX=2`, or stop the stream profile for a backfill |
| Port already in use | Another local service | Change the host port (e.g. `SPARK_UI_PORT`) in `.env` |
| Producer cannot connect (HTTP 451) | Binance blocks the region or VPN | Disable the VPN; the default `data-stream.binance.vision` endpoint is market-data only |
| Extractor exits non-zero | RPC rate limit (429) or error | Lower `workers`, or set `ETH_RPC_URL` to a provider with a free API key |

## Roadmap

| Milestone | Scope | Status |
|---|---|---|
| KT1 | Domain, personas, 12 batch and 5 streaming questions ([`EtherFlow.pdf`](EtherFlow.pdf)) | done |
| KT2 | Architecture diagram, all components containerized and wired, data lake definition, automated loading, stream ingestion | done |
| KT3 | Q1–Q12 with Spark SQL window functions in the curated zone, S1–S5 stream processors with windows and stream–stream / stream–batch joins, Kibana dashboards | in progress |

## Documentation

The detailed documents are written in Serbian:

- [`docs/architecture.md`](docs/architecture.md): diagram, components and responsibilities, data flow
- [`docs/data-lake.md`](docs/data-lake.md): zone definitions, schemas, rules, replay and rebuild
- [`docs/design-session.md`](docs/design-session.md): architecture design session, quality attributes, decision log, changes since KT1
- [`docs/demo-kt2.md`](docs/demo-kt2.md): step-by-step KT2 demo runbook

## Author and license

Branislav Stojković (E2 64/2025), Faculty of Technical Sciences, University of Novi Sad.
Coursework for *Architecture of Big Data Systems*. No open-source license has been chosen yet, so all rights are reserved by default.
