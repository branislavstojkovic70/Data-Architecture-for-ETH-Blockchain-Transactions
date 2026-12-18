# EtherFlow – DeFi Blockchain Analytics Platform

Projekat iz predmeta **Arhitektura sistema velikih skupova podataka** (ASVSP), FTN Novi Sad.
Autor: Branislav Stojković, E2 64/2025.

EtherFlow analizira Ethereum mrežu i ETH tržište za dve persone:

- **Marko Petrović (31), DeFi trejder** – kada je gas najjeftiniji, koliku napojnicu (priority fee) da da, kada tržište postaje opasno.
- **Jelena Marković (38), risk i compliance analitičarka na berzi** – ko nosi najveći deo volumena, koje adrese se ponašaju kao botovi, gde korisnici gube novac, da li je skok cene manipulacija.

Dva izvora različitog porekla:

| | Primarni skup (paketna obrada) | Tok (obrada u realnom vremenu) |
|---|---|---|
| Izvor | Ethereum mainnet, JSON-RPC čvor | Binance javni WebSocket (bez ključa) |
| Prikupljanje | Sopstveni Go extractor `ethcsv` (`eth_getBlockByNumber`, `eth_getBlockReceipts`) | Python producer → Kafka |
| Format | CSV, 24 kolone, jedan red = jedna transakcija | JSON: `ethusdt@trade`, `ethusdt@bookTicker` |
| Obim | 2,15 GB, 5.378.938 transakcija (blokovi 26.501.576–26.521.965, 26–29. 11. 2026), ~0,75 GB novih podataka dnevno | desetine poruka u sekundi |

## Arhitektura

![Arhitektura](docs/architecture.png)

Paketna traka: Airflow pokreće extractor, CSV se bez izmena kopira u **raw** zonu na HDFS-u, Spark ga čisti i obogaćuje u **transformed** zonu (Delta Lake, `MERGE` po `tx_hash`) i proverava kvalitet; u KT3 Spark SQL sa window funkcijama puni **curated** zonu, a rezultati idu u Elasticsearch i Kibanu.
Traka toka: producer šalje Binance poruke u Kafku, a jedna Spark Structured Streaming aplikacija ih arhivira u raw (append-only Delta), iz te arhive puni transformed (bronze → silver) i, direktno iz Kafke, već u KT2 upisuje minutne sveće u Elasticsearch; u KT3 dobija prozore i spajanja (tok-tok i tok-paket).
Detalji: [`docs/architecture.md`](docs/architecture.md).

## Tehnologije

| Komponenta | Verzija | Kontejner |
|---|---|---|
| HDFS (Hadoop) | 3.5.0, 1 namenode + 2 datanode-a, replikacija 2 | sopstvena multi-arch slika `hadoop/` (`eclipse-temurin:17-jre`) |
| Apache Spark | 4.1.4 (Scala 2.13, Java 17), standalone master + 2 workera | `spark/` (`apache/spark:4.1.4-scala2.13-java17-python3-ubuntu`) |
| Delta Lake | 4.5.0 (`delta-spark_4.1_2.13`) | jar u Spark slici |
| Konektori | `spark-sql-kafka-0-10_2.13:4.1.4`, `elasticsearch-spark-41_2.13:9.6.0` | preuzeti pri izgradnji slike (rad bez interneta) |
| Apache Kafka | 4.4.0, KRaft, jedan broker | `apache/kafka:4.4.0` |
| Elasticsearch, Kibana | 9.6.0 | zvanične Elastic slike |
| Apache Airflow | 3.4.1 (Python 3.12), LocalExecutor + PostgreSQL 17 | `airflow/` (zvanična slika + docker CLI + `ethcsv`) |
| Go extractor `ethcsv` | Go 1.27 | `extractor/` (multi-stage → `scratch`) |
| Python producer | Python 3.12, `confluent-kafka` 2.16.2, `websockets` 17.4 | `producer/` (`python:3.12-slim`) |
| Kafka UI | kafbat v1.5.1 | `kafbat/kafka-ui:v1.5.1` |

Sve verzije su fiksirane u [`.env.example`](.env.example).

## Brzi start

**Preduslovi:** Docker Desktop (Compose v2) sa **≥ 12 GB memorije** za sve profile odjednom, 16 GB udobno (Settings → Resources). Sa ~8 GB: batch i tok pokretati odvojeno, Kibanu samo uz jedan od njih, i nikad dodatni `spark-submit` dok radi profil `stream` (kernel tada gasi Elasticsearch zbog memorije). Okvirno 25 GB slobodnog prostora na disku (slike ~14 GB, početni skup u HDFS-u sa replikacijom 2 još nekoliko GB).

```bash
git clone <repo> && cd Data-Architecture-for-ETH-Blockchain-Transactions
cp .env.example .env                 # promeni AIRFLOW_DB_PASSWORD, AIRFLOW_JWT_SECRET i AIRFLOW_FERNET_KEY (komanda je u .env.example)
docker compose --profile stream --profile batch --profile tools build

docker compose up -d                                   # jezgro: HDFS, Spark, Elasticsearch, Kibana
docker compose --profile stream up -d                  # + Kafka, producer, stream-app
docker compose --profile batch up -d                   # + Airflow (PostgreSQL, api-server, scheduler, dag-processor)
docker compose --profile stream --profile tools up -d kafka-ui   # Kafka UI (zavisi od Kafke iz profila stream)

docker compose --profile stream --profile batch --profile tools ps -a
```

| Profil | Servisi |
|---|---|
| jezgro (bez profila) | `namenode`, `datanode1`, `datanode2`, `hdfs-init`, `spark-master`, `spark-worker1`, `spark-worker2`, `elasticsearch`, `kibana` |
| `stream` | `kafka`, `kafka-init`, `producer`, `stream-app` |
| `batch` | `airflow-db`, `airflow-init`, `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` |
| `tools` | `extractor` (pokreće se na zahtev), `kafka-ui` |

Ukupno 20 servisa. Čekaju jedni druge preko healthcheck-ova; `hdfs-init`, `kafka-init` i `airflow-init` se završe sa `Exited (0)`. `elasticsearch`, `producer`, `stream-app`, `airflow-apiserver`, `airflow-scheduler` i `airflow-dag-processor` imaju `restart: unless-stopped`.
Zaustavljanje: `docker compose --profile stream --profile batch --profile tools stop` (podaci ostaju u volumenima; `down -v` ih briše).

## Portovi

Svi portovi su vezani samo za `127.0.0.1`.

| Servis | Adresa |
|---|---|
| HDFS NameNode UI | http://localhost:9870 |
| Spark master UI | http://localhost:8088 (`SPARK_UI_PORT`) |
| Spark UI batch posla (dok radi) | http://localhost:4040 |
| Spark UI aplikacije toka | http://localhost:4041 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |
| Airflow | http://localhost:8080 (bez prijave, lokalni korisnik je admin) |
| Kafka UI | http://localhost:8085 |
| Kafka sa hosta | `localhost:9094` |

## Učitavanje podataka

Učitavanje radi DAG `eth_batch_pipeline` u Airflow-u:

```
compute_range → extract_eth → ingest_raw → save_last_block → transform → quality_check
                                           save_last_block → cleanup_landing
```

DAG je pri prvom startu pauziran: u Airflow UI-ju ga otpauziraj (ili `docker compose --profile batch exec airflow-apiserver airflow dags unpause eth_batch_pipeline`). Na računaru sa malo memorije ostavi ga pauziranog kada ga ne koristiš, da zakazani run u 02:00 UTC (7.200 blokova) ne krene sam.
Pokreće se dugmetom **Trigger** u UI-ju (forma sa parametrima) ili iz terminala sa `airflow dags trigger … --conf '{…}'`.

| Parametar | Podrazumevano | Značenje |
|---|---|---|
| `mode` | `incremental` | `incremental` preuzima nove blokove; `seed` učitava postojeći fajl iz `data/landing` bez extractora |
| `max_blocks` | 7200 | Najviše blokova po pokretanju (≈ 1 dan ≈ 0,75 GB ≈ 15 min). Za demo: 50 |
| `seed_file` | – | Samo za `seed`: fajl u `data/landing` sa imenom `eth_<start>_<end>.csv` |
| `workers`, `batch` | 4, 10 | Paralelizam extractora (`-workers`, `-batch`) |
| `keep_landing` | `false` | Ne briši CSV iz landing-a posle učitavanja u raw |

**1. Početni skup (seed).** Skup od 2 GB nije u repozitorijumu. Ako ga imaš kao CSV iz `ethcsv`, stavi ga u landing pod imenom koje nosi opseg blokova i pokreni `seed`:

```bash
cp -c ~/Desktop/ethcsv/eth_transactions.csv data/landing/eth_26501576_26521965.csv   # macOS: APFS klon, bez dodatnog prostora
docker compose --profile batch exec airflow-apiserver airflow dags trigger eth_batch_pipeline \
  --conf '{"mode": "seed", "seed_file": "eth_26501576_26521965.csv"}'
```

Seed prolazi isti lanac kao i inkrementalno učitavanje (raw → transformed → provera kvaliteta) i postavlja vodeni žig na poslednji blok iz fajla. Izmereno: 1 min 47 s (kopija u raw 11,5 s, transformacija 67 s, provera 24 s), 5.378.938 redova u transformed.
Bez gotovog CSV-a: ručno pokretanje u `incremental` režimu na praznom lake-u preuzima poslednjih `max_blocks` finalizovanih blokova.

**2. Inkrementalno.** Zakazano svaki dan u 02:00 UTC. Opseg počinje od vodenog žiga (max od Airflow Variable `eth_last_block` i najvećeg bloka iz imena fajlova u raw zoni), ima najviše `max_blocks` blokova i završava se na **finalizovanom** bloku (bez reorganizacija lanca). Zakazani run na praznom lake-u se preskače.

**3. Demo.** Ručni run sa `max_blocks = 50` (≈ 5 MB) prolazi ceo DAG za manje od minuta (izmereno 49 s, 12.571 transakcija):

```bash
docker compose --profile batch exec airflow-apiserver airflow dags trigger eth_batch_pipeline \
  --conf '{"mode": "incremental", "max_blocks": 50}'
```

**4. Ručno pokretanje extractora** (npr. za dopunu rupe u opsegu), pa `seed` sa tim fajlom:

```bash
docker compose run --rm extractor -rpc https://ethereum-rpc.publicnode.com \
  -start 26501636 -end 26501645 -size-mb 1048576 -out /data/landing/eth_26501636_26501645.csv
```

Extractor ide unazad od `-end` do `-start`; izlazi sa kodom ≠ 0 ako opseg nije kompletan (greška RPC-a ili prekid).

**Tok** nema poseban korak: `docker compose --profile stream up -d` pokreće producer i `stream-app`, koji odmah pišu u raw i transformed zonu i u indeks `stream-trades-1m` (prvi dokument posle ~2 minuta). Kibana data view za taj indeks:

```bash
curl -X POST 127.0.0.1:5601/api/data_views/data_view -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"data_view":{"id":"stream-trades-1m","title":"stream-trades-1m","name":"stream-trades-1m","timeFieldName":"window_start"},"override":true}'
```

Spark posao se može pokrenuti i ručno, unutar Spark slike:

```bash
docker exec spark-master /opt/spark/bin/spark-submit --py-files /opt/etherflow/jobs/common.py \
  /opt/etherflow/jobs/batch/02_transform.py --rebuild
```

Batch poslovi uzimaju najviše `BATCH_CORES_MAX` jezgara (podrazumevano 2, da ostane mesta za tok); za veliki backfill bez toka postavi 4 u `.env`.

## Data lake

| Zona | Putanja | Format | Particija |
|---|---|---|---|
| Raw (bronze) | `/lake/raw/ethereum/transactions`, `/lake/raw/binance/{trades,book}` | originalni CSV + manifest; append-only Delta sa originalnim JSON-om | `ingest_date`; `date` |
| Transformed (silver) | `/lake/transformed/ethereum/transactions`, `/lake/transformed/binance/{trades,book}` | Delta (zstd) | `day` |
| Curated (gold) | `/lake/curated/...` | Delta | KT3 |

Raw je nepromenljiv, transformed je idempotentan (insert-only `MERGE`, CHECK ograničenja) i može se ponovo izgraditi iz raw-a (`02_transform.py --rebuild`), a stare verzije Delta tabela ostaju 30 dana (time travel). Tabele toka dobijaju po jedan mali fajl po minutu; `stream-app` jednom na sat sažima zatvorene dane (`OPTIMIZE`).
Potpuna definicija zona, šeme i pravila: [`docs/data-lake.md`](docs/data-lake.md).

## Struktura repozitorijuma

```
.
├── compose.yaml            svi servisi i profili
├── .env.example            verzije, resursi, portovi, tajne (kopirati u .env)
├── hadoop/                 sopstvena Hadoop 3.5.0 slika, core-site.xml, hdfs-site.xml
├── spark/
│   ├── Dockerfile          Spark 4.1.4 + Delta + konektori
│   ├── conf/               spark-defaults.conf, log4j2.properties
│   └── jobs/
│       ├── common.py       putanje, šema, SparkSession
│       ├── batch/          01_ingest_raw.py, 02_transform.py, 03_quality.py
│       └── stream/         stream_app.py, fairscheduler.xml
├── airflow/
│   ├── Dockerfile          Airflow 3.4.1 + docker CLI + ethcsv
│   └── dags/               eth_batch_pipeline.py
├── extractor/              Go extractor ethcsv
├── producer/               Binance WebSocket → Kafka
├── data/landing/           prihvatni direktorijum za CSV (van git-a)
├── docs/                   arhitektura, data lake, sesija projektovanja, demo
├── ASVSP - Tehnička specifikacija (2).pdf   specifikacija predmeta
└── EtherFlow.pdf           KT1 prezentacija
```

## Kontrolne tačke

| | Sadržaj | Status |
|---|---|---|
| KT1 | Domen, persone, 12 paketnih i 5 pitanja nad tokom ([`EtherFlow.pdf`](EtherFlow.pdf)) | završeno |
| KT2 | Dijagram, sve komponente u kontejnerima i povezane, definicija data lake-a, automatsko učitavanje u raw i transformed, arhiviranje toka, dokaz serving putanje | ovaj release |
| KT3 | 12 upita sa window funkcijama (Q1–Q12) i curated zona, 5 obrada toka sa prozorima i spajanjima (S1–S5), Kibana dashboardi (Q1, Q6, Q8 i dalje), orkestracija celog lanca | planirano |

Slajdovi 14 i 16 KT1 prezentacije (BigQuery, CoinGecko, Citus, Metabase) zamenjeni su dijagramom iznad; obrazloženje je u [`docs/design-session.md`](docs/design-session.md#9-promene-u-odnosu-na-kt1).

## Dokumentacija

- [`docs/architecture.md`](docs/architecture.md) – dijagram, komponente i zaduženja, tok podataka
- [`docs/data-lake.md`](docs/data-lake.md) – definicija zona, šeme, pravila, ponovna obrada
- [`docs/design-session.md`](docs/design-session.md) – sesija projektovanja: upitnik, ciljevi, bolne tačke, atributi kvaliteta, dnevnik odluka
- [`docs/demo-kt2.md`](docs/demo-kt2.md) – scenario odbrane KT2
