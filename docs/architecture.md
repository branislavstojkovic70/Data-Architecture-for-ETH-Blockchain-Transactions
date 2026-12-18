# Arhitektura sistema – EtherFlow

![Arhitektura](architecture.png)

Izvor dijagrama: [`architecture.mmd`](architecture.mmd) (Mermaid). Ponovno generisanje:

```bash
docker run --rm -u "$(id -u):$(id -g)" -v "$PWD/docs":/data minlag/mermaid-cli:12.0.1 \
  -i architecture.mmd -o architecture.png -s 3 -b white
```

## Komponente i zaduženja

| Komponenta | Zaduženje | Zašto baš ona | Kontejner |
|---|---|---|---|
| Go extractor `ethcsv` | Preuzima blokove i receipts sa Ethereum RPC čvora i piše CSV (24 kolone) | Paralelni batch RPC zahtevi; jedan statički binarni fajl | `extractor/` (multi-stage → `scratch`), ugrađen i u Airflow sliku |
| Python producer | Čita Binance WebSocket, dodaje `ingest_ts`, proređuje bookTicker, šalje u Kafku | Jednostavan asinhroni WebSocket klijent; bookTicker nema vreme događaja | `producer/` (`python:3.12-slim`) |
| Apache Kafka 4.4 (KRaft) | Bafer i trajni log poruka toka (retencija 72 h) | Razdvaja izvor od obrade; ponovno čitanje posle pada (QA2) | `apache/kafka:4.4.0` |
| HDFS (Hadoop 3.5) | Data lake sa raw, transformed i curated zonom | Obrađen na predmetu; direktno podržan u Spark-u; atomični rename za Delta log | `hadoop/` (sopstvena arm64 slika), 1 namenode + 2 datanode-a |
| Apache Spark 4.1 | Paketna obrada (Spark SQL, window funkcije) i Structured Streaming | Jedan alat i jedan jezik (PySpark) za paket i tok | `spark/` (`apache/spark:4.1.4`), master + 2 workera; aplikacija toka kao servis `stream-app` |
| Delta Lake 4.5 | Format tabela u transformed i curated zoni i za sirovu arhivu toka u raw zoni (`delta.appendOnly=true`) | ACID, `MERGE` (idempotentno učitavanje), time travel, osvežavanje statičke strane spajanja; append-only sprovodi sama tabela | jar u Spark slici |
| Elasticsearch 9.6 | Skladište rezultata paketne obrade i obrade tokova (u KT2 indeks `stream-trades-1m`) | Brze agregacije nad vremenskim serijama; naveden u zahtevu predmeta | `docker.elastic.co/elasticsearch/elasticsearch:9.6.0`, `restart: unless-stopped` |
| Kibana 9.6 | Dashboardi za obe persone | Prirodan par sa Elasticsearch-om | `docker.elastic.co/kibana/kibana:9.6.0` |
| Apache Airflow 3.4 | Orkestracija paketnog pipeline-a (extractor → Spark poslovi) | DAG kao kod, ponovni pokušaji, UI | `airflow/` (`apache/airflow:3.4.1-python3.12` + docker CLI + `ethcsv`), PostgreSQL 17, zajednički Fernet ključ iz `.env` |

## Tok podataka

**Paketno (DAG `eth_batch_pipeline`):** Airflow izračuna opseg blokova (od vodenog žiga do najviše `max_blocks` blokova, samo do finalizovanog bloka) i pokrene `ethcsv` → CSV u `data/landing` → `01_ingest_raw` ga bajt po bajt kopira u **raw** (uz manifest) → `02_transform` ga čisti, tipizira, obogaćuje i radi insert-only `MERGE` po `tx_hash` u **transformed** (Delta) → `03_quality` proverava kvalitet i zaustavlja DAG ako provera padne. Spark poslove Airflow pokreće sa `docker exec spark-master spark-submit`. U KT3 se dodaje `04_curated`: 12 upita sa window funkcijama i profili u **curated** (Delta), indeksirani u Elasticsearch.

**U realnom vremenu (servis `stream-app`):** Binance WebSocket → producer (dodaje `ingest_ts`) → Kafka (`binance.ethusdt.trades`, `binance.ethusdt.book`) → jedna Spark Structured Streaming aplikacija sa pet upita:
- `raw_trades`, `raw_book`: Kafka → **raw**, append-only Delta tabele sa originalnim JSON-om i Kafka metapodacima;
- `transformed_trades`, `transformed_book`: raw Delta arhiva (kao izvor toka) → parsirane trgovine i bookTicker snimci u **transformed** – bronze → silver, kako preporučuje predavanje 05;
- `trades_1m_es`: Kafka → minutne sveće (OHLC, VWAP, prodajni volumen) → Elasticsearch indeks `stream-trades-1m` → Kibana. To je brza putanja (speed path) i dokaz serving sloja već u KT2; ako ES ne radi, čeka samo ovaj upit, a upis u lake ide dalje.

Pozadinska nit jednom na sat sažima zatvorene dane četiri tabele toka (`OPTIMIZE`). U KT3 ista aplikacija dobija S1–S5 sa prozorima, spajanjem toka sa tokom (trade + bookTicker) i toka sa curated profilima (tok-paket).

Zone, šeme i pravila: [`data-lake.md`](data-lake.md). Sesija projektovanja, razmatrane alternative i dnevnik odluka: [`design-session.md`](design-session.md). Scenario odbrane KT2: [`demo-kt2.md`](demo-kt2.md).
