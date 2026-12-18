# Data lake – definicija zona

EtherFlow koristi **medaljonsku arhitekturu** (medallion architecture) na HDFS-u sa tri zone: **raw**, **transformed** i **curated**.
To su nazivi iz specifikacije predmeta; predavanje 05 (s.156) ih navodi kao sinonime za bronze, silver i gold.
Transformed i curated zona su Delta Lake tabele, pa je sistem jezersko skladište podataka (data lakehouse).

Ovaj dokument je ugovor (contract) između poslova koji pišu i čitaju lake: gde su podaci, u kom formatu, ko ih piše i koja pravila važe.

## 1. Raspored na HDFS-u

```
hdfs://namenode:8020/
├── lake/
│   ├── raw/                                         bronze: podaci kakvi su stigli
│   │   ├── ethereum/transactions/
│   │   │   └── ingest_date=YYYY-MM-DD/
│   │   │       ├── eth_<start>_<end>.csv            originalni CSV iz ethcsv, bajt po bajt
│   │   │       └── _manifest_eth_<start>_<end>.csv.json
│   │   └── binance/
│   │       ├── trades/   date=YYYY-MM-DD/           Delta, append-only, originalni JSON + Kafka metapodaci
│   │       └── book/     date=YYYY-MM-DD/
│   ├── transformed/                                 silver: očišćeno, tipizirano, obogaćeno
│   │   ├── ethereum/transactions/ day=YYYY-MM-DD/   Delta
│   │   └── binance/
│   │       ├── trades/   day=YYYY-MM-DD/            Delta
│   │       └── book/     day=YYYY-MM-DD/            Delta
│   └── curated/                                     gold: rezultati upita i profili (KT3)
└── checkpoints/
    └── stream/<upit>_v1/                            checkpoint-i Structured Streaming upita
```

Direktorijume `/lake/raw/...`, `/lake/transformed`, `/lake/curated` i `/checkpoints` pravi jednokratni servis `hdfs-init` čim su oba datanode-a zdrava.
Sve putanje su definisane na jednom mestu, u `spark/jobs/common.py` (`LAKE = hdfs://namenode:8020/lake`, `RAW_ETH_TX`, `TRANSFORMED_ETH_TX`, `RAW_BINANCE_TRADES`, `RAW_BINANCE_BOOK`, `TRANSFORMED_BINANCE_TRADES`, `TRANSFORMED_BINANCE_BOOK`, `CHECKPOINTS`).

**Prihvatni direktorijum (landing)** nije deo lake-a. To je `./data/landing` na hostu, montiran u Airflow, Spark i extractor kontejnere kao `/data/landing`.
Extractor tu piše CSV, `01_ingest_raw` ga kopira u raw zonu, a zadatak `cleanup_landing` ga briše kada je bezbedno u raw zoni (osim ako je zadato `keep_landing=true`).
Landing je van git-a (`.gitignore`).

## 2. Zone na jednom mestu

| | Raw (bronze) | Transformed (silver) | Curated (gold) |
|---|---|---|---|
| **Sadržaj** | Ethereum: CSV iz extractora bez ikakve izmene. Binance: svaka Kafka poruka kao originalni JSON tekst + Kafka metapodaci | Deduplikovano, tipizirano, UTC, wei → ETH/gwei, izvedene kolone (sat, dan, kategorija tx, klasa vrednosti); Binance poruke parsirane u kolone | Rezultati 12 paketnih upita (window funkcije) i profili za spajanje sa tokom (KT3) |
| **Format** | Ethereum: CSV + JSON manifest. Binance: Delta (`delta.appendOnly=true`) | Delta Lake (Parquet + `_delta_log`), kompresija zstd | Delta Lake |
| **Particionisanje** | `ingest_date` (Ethereum), `date` = datum Kafka zapisa (Binance) | `day` = datum bloka (Ethereum), datum događaja (Binance) | po tabeli (KT3) |
| **Ko piše** | `01_ingest_raw.py` (Airflow DAG `eth_batch_pipeline`); upiti `raw_trades`, `raw_book` u `stream_app.py` (iz Kafke) | `02_transform.py` (DAG); upiti `transformed_trades`, `transformed_book` u `stream_app.py` (iz raw Delta arhive) | `04_curated.py` (KT3) |
| **Ko čita** | `02_transform.py`; upiti `transformed_*` (Delta kao izvor toka); ponovna obrada (replay) | `03_quality.py`, KT3 upiti, ad hoc analize | Elasticsearch/Kibana, spajanje tok-paket (KT3) |
| **Glavno pravilo** | Nepromenljivo (immutable): samo dodavanje, nikad izmena ni brisanje | Može se uvek ponovo izgraditi iz raw zone; upis je idempotentan | Može se uvek ponovo izračunati iz transformed zone |

## 3. Pravila

### 3.1 Raw zona je nepromenljiva

- **Ethereum CSV se kopira bajt po bajt.** `01_ingest_raw.py` prvo proverava zaglavlje (mora biti tačno 24 kolone u redosledu iz poglavlja 5.1) i da opseg u imenu fajla odgovara argumentima `--start`/`--end`, pa preko Hadoop FileSystem API-ja iz drajvera kopira fajl u `_tmp_<ime>` i zatim ga atomično preimenuje (`rename`) u konačno ime. Čitači nikad ne vide pola fajla: Spark pri čitanju direktorijuma preskače fajlove čije ime počinje sa `_` ili `.`, pa ni manifest ne smeta čitanju CSV-a.
- **Manifest** `_manifest_<ime>.json` beleži `file`, `bytes`, `sha256`, `start`, `end`, `ingest_date` i `ingested_at`. To su "dodatne kolone metapodataka" koje predavanje 05 (s.157) traži za bronzani sloj: vreme učitavanja i poreklo.
- **Idempotentnost i zaštita od prepisivanja:** ako fajl istog imena već postoji i iste je veličine, posao se završava bez izmene (ponovljeni zadatak je bezbedan). Ako postoji sa drugačijom veličinom, posao pada: raw se ne prepisuje.
- **Ime fajla nosi opseg blokova** (`eth_<start>_<end>.csv`). Airflow iz imena fajlova u raw zoni (preko WebHDFS-a) računa vodeni žig (watermark) "najveći učitani blok".
- **Binance arhiva je Delta tabela sa `delta.appendOnly=true`.** Nepromenljivost tu ne zavisi od dogovora nego je sprovodi sama tabela: Delta odbija svaku operaciju koja bi obrisala ili izmenila postojeće redove (`DELETE`, `UPDATE`, `MERGE` sa brisanjem). Kolona `value` čuva originalnu poruku tačno kako je došla iz Kafke.
- Ethereum raw se, u krajnjem slučaju, može ponovo preuzeti sa RPC čvora (finalizovani blokovi se nikad ne menjaju). Binance poruke ne mogu: Kafka ih čuva 72 h, posle toga je raw arhiva jedina kopija. Zato je za Binance append-only sproveden tabelom.

### 3.2 Transformed zona je idempotentna i proverena

- **Eksplicitna šema** (`RAW_ETH_SCHEMA`), bez zaključivanja tipova (schema inference). Čitanje CSV-a ide sa `mode=FAILFAST` (pogrešan red obara posao umesto da tiho postane `null`), `enforceSchema=false` (Spark proverava zaglavlje fajla prema šemi) i `spark.sql.csv.parser.columnPruning.enabled=false`. Bez ovog poslednjeg Spark parsira samo kolone koje upit koristi, pa FAILFAST ne bi uhvatio neispravnu vrednost u koloni koja se ne čita.
- **ANSI SQL je uključen** (podrazumevano u Spark 4): pogrešan cast ili deljenje nulom je greška, a ne tihi `null`. Gde je `null` ispravan rezultat koristi se `try_divide` (npr. `gas_usage_ratio`) i `try_cast` (Binance cene i količine stižu kao tekst).
- **Deduplikacija po `tx_hash`:** u okviru jednog učitavanja `dropDuplicates(["tx_hash"])`, a između učitavanja **insert-only `MERGE`**:
  ```
  t.day IN (DATE'2026-11-29', ...) AND t.day = s.day AND t.tx_hash = s.tx_hash
  WHEN NOT MATCHED THEN INSERT *
  ```
  Lista datuma kao literal omogućava Delti da pročita samo particije dana koje novo učitavanje dotiče (partition pruning na ciljnoj tabeli). Bez nje bi svaki `MERGE` skenirao celu tabelu (u istoriji demo učitavanja predikat je sveden na `day = 2026-11-29`). Posao u log upisuje `operationMetrics` poslednjeg commit-a (npr. `numTargetRowsInserted`). Kada insert-only `MERGE` nema šta da ubaci, Delta **ne pravi novi commit**; zato posao poredi verziju pre i posle i u tom slučaju upisuje `MERGE inserted 0 rows … (still at vN)`. Ponovno pokretanje istog učitavanja zato ne menja ni podatke ni verziju tabele.
- **Prvo punjenje i `--rebuild`** pišu celu tabelu (`repartition("day")` + `partitionBy("day")`, jedan veći fajl po danu umesto mnogo malih), a zatim dodaju **CHECK ograničenja**:
  - `required_fields`: `tx_hash IS NOT NULL AND block_number IS NOT NULL AND from_address IS NOT NULL`
  - `gas_used_le_limit`: `gas_used <= gas_limit`

  Delta proverava ograničenja pri svakom budućem upisu, bez obzira ko piše; upis koji ih krši pada ceo (ACID).
- **Kontrola kvaliteta posle svakog učitavanja** (`03_quality.py`, poglavlje 12.1 tehničke specifikacije):

  | Provera | Ako ne prođe |
  |---|---|
  | jedinstvenost `tx_hash` | DAG staje (exit 1) |
  | `status ∈ {0, 1}` | DAG staje |
  | `gas_used ≤ gas_limit` | DAG staje |
  | obavezna polja (`tx_hash`, `block_number`, `from_address`) nisu `null` | DAG staje |
  | tabela nije prazna | DAG staje |
  | `effective_gas_price ≥ base_fee` za tip ≥ 2 | upozorenje |
  | kontinuitet blokova (`max − min + 1 = broj različitih blokova`) | upozorenje sa listom prvih 20 opsega koji nedostaju (prazni blokovi su legalni) |

### 3.3 Zajednička pravila za Delta tabele

- **Zadržavanje obrisanih fajlova 30 dana** (`delta.deletedFileRetentionDuration = interval 30 days`) na svim Delta tabelama. `VACUUM` ne briše fajlove mlađe od 30 dana, pa je time travel unazad 30 dana uvek moguć.
- **Kompresija zstd** (`spark.sql.parquet.compression.codec zstd`): manji fajlovi od podrazumevanog Snappy-ja uz sličnu brzinu čitanja.
- **Mali fajlovi:** paketni upisi rade `repartition("day")`. Streaming upisi prave jedan fajl po particiji po triggeru (`coalesce(1)`, trigger 1 min, ~1.440 malih fajlova dnevno po tabeli), a pozadinska nit u `stream_app.py` jednom na sat radi `OPTIMIZE … WHERE <particija> < current_date()` na sve četiri tabele toka: samo **zatvoreni** dani se spajaju u nekoliko velikih fajlova, tekući dan se ne dira, a već sažet dan je no-op. `OPTIMIZE` commit nema novih podataka (`dataChange=false`), pa ga čitaoci i Delta izvor toka preskaču.
- **Zašto ne Delta auto compaction:** prvobitno je bio uključen `delta.autoOptimize.autoCompact`. Delta broj malih fajlova drži samo u memoriji drajvera, pa je posle restarta aplikacije prvi commit sažeo sve fajlove, a svaki sledeći ponovo prepisivao celu dnevnu particiju (rast kvadratan u vremenu, a stari fajlovi ostaju 30 dana zbog zadržavanja). Svojstvo je uklonjeno sa sve četiri tabele (`UNSET TBLPROPERTIES`, vidi se kao jedan commit u njihovoj istoriji).
- **`VACUUM` se još ne pokreće** (otvorena stavka): obrisani fajlovi ostaju na HDFS-u dok se ne zakaže `VACUUM` stariji od 30 dana.
- **Replikacija 2** na HDFS-u (`dfs.replication=2`, a i `spark.hadoop.dfs.replication=2` u Spark-u): svaki blok postoji na oba datanode-a.
- **Sva vremena su u UTC** (`spark.sql.session.timeZone UTC`).

## 4. Tok podataka kroz zone

**Paketno (Airflow DAG `eth_batch_pipeline`):**

```
compute_range → extract_eth → ingest_raw → save_last_block → transform → quality_check
                                           save_last_block → cleanup_landing
```

| Zadatak | Zona | Šta radi |
|---|---|---|
| `compute_range` | – | Opseg blokova: od vodenog žiga + 1 do najviše `max_blocks` blokova, ograničeno na **finalizovani** blok (`seed` režim: opseg iz imena postojećeg fajla) |
| `extract_eth` | landing | `ethcsv -start … -end …` → `eth_<start>_<end>.csv.part`, pa `mv` u konačno ime tek kad extractor uspe |
| `ingest_raw` | raw | `01_ingest_raw.py` (bajt-kopija + manifest) |
| `save_last_block` | – | Airflow Variable `eth_last_block` = max(stara vrednost, `end`); nikad ne ide unazad |
| `transform` | transformed | `02_transform.py --ingest-date <datum>` (MERGE) |
| `quality_check` | transformed | `03_quality.py` |
| `cleanup_landing` | landing | briše CSV iz landing-a (podaci su već u raw zoni) |

**Tok (servis `stream-app`, jedna Spark aplikacija sa pet upita):**

| Upit | Izvor | Odredište | Trigger | Početni offset |
|---|---|---|---|---|
| `raw_trades` | Kafka `binance.ethusdt.trades` | `raw/binance/trades` | 1 min | earliest |
| `raw_book` | Kafka `binance.ethusdt.book` | `raw/binance/book` | 1 min | earliest |
| `transformed_trades` | raw Delta `raw/binance/trades` (Delta kao izvor toka) | `transformed/binance/trades` | 1 min | sve verzije od početka |
| `transformed_book` | raw Delta `raw/binance/book` | `transformed/binance/book` | 1 min | sve verzije od početka |
| `trades_1m_es` | Kafka `binance.ethusdt.trades` | Elasticsearch indeks `stream-trades-1m` | 30 s | latest |

`trades_1m_es` je dokaz serving putanje u KT2: tumbling prozor od 1 minuta sa watermark-om od 30 s računa OHLC, VWAP, volumen, prodajni volumen i broj trgovina, i upisuje ih preko `foreachBatch` sa ID-jem dokumenta = početak prozora u ms (ponovljeni batch prepisuje isti dokument). Indeks ima eksplicitno mapiranje (`window_start`/`window_end` kao `date`, jer ih konektor piše kao epoch ms; cene i volumeni `double`) i 0 replika, pa je zelen na jednom čvoru. Ako Elasticsearch ne radi, čeka samo ovaj upit (proverava ES svakih 15 s); upiti ka lake-u rade dalje, a propušteni prozori se upišu kada se ES vrati. KT3 dodaje S1–S5.

**Zašto transformed čita raw arhivu, a serving putanja Kafku.** Predavanje 05 (s.163) ne preporučuje upis u silver direktno iz uvlačenja: oštećen zapis ili promena šeme bi prekinuli lanac, a bronzani sloj je tampon. Zato:
1. `raw_*` upiti samo arhiviraju Kafka poruke (bez parsiranja, ne mogu da padnu na sadržaju poruke);
2. `transformed_*` upiti čitaju **raw Delta tabelu kao izvor toka** (bronze → silver) i parsiraju je; oštećena poruka ili promena šeme utiče samo na korak raw → transformed, a raw arhiva ostaje cela;
3. transformed se uvek može ponovo izgraditi iz raw-a istim funkcijama (`parse_trades`, `parse_book`), paketno ili novim checkpoint-om;
4. samo `trades_1m_es` (i u KT3 S1–S5) čita Kafku direktno, jer je to brza putanja (speed path) gde kašnjenje jednog triggera više nije prihvatljivo.

Transformed Binance tabele su čisto parsiranje bez posebne deduplikacije: jedinstvenost dolazi iz raw-a (idempotentni producer, exactly-once Delta sink iz Kafke, Delta izvor čita svaki commit tačno jednom). Provera: 0 duplikata `trade_id`.

## 5. Šema (schema contract)

### 5.1 Raw – Ethereum CSV (24 kolone, tačan redosled iz `ethcsv`)

Tipovi su oni iz `RAW_ETH_SCHEMA` u `spark/jobs/common.py`, sa kojima Spark čita raw.

| # | Kolona | Spark tip | Napomena |
|---|---|---|---|
| 1 | `block_number` | long | |
| 2 | `block_hash` | string | |
| 3 | `block_timestamp` | long | Unix sekunde |
| 4 | `block_time_utc` | string | `YYYY-MM-DD HH:MM:SS`, UTC |
| 5 | `miner` | string | primalac naknade bloka (builder) |
| 6 | `base_fee_per_gas` | long | wei |
| 7 | `tx_hash` | string | jedinstveni ključ |
| 8 | `tx_index` | int | pozicija u bloku |
| 9 | `from_address` | string | |
| 10 | `to_address` | string | prazno ⇔ kreiranje ugovora |
| 11 | `value_wei` | decimal(38,0) | do 23 cifre, ne staje u `long` |
| 12 | `value_eth` | decimal(38,18) | |
| 13 | `gas_limit` | long | |
| 14 | `gas_price` | long | wei |
| 15 | `max_fee_per_gas` | long | wei; prazno za tip 0 i 1 |
| 16 | `max_priority_fee_per_gas` | long | wei; prazno za tip 0 i 1 |
| 17 | `nonce` | long | |
| 18 | `tx_type` | short | 0 legacy, 1 access list, 2 EIP-1559, 3 blob, 4 EIP-7702 |
| 19 | `input_method_id` | string | prva 4 bajta calldata (`0x…`) |
| 20 | `input_size_bytes` | int | |
| 21 | `gas_used` | long | iz receipt-a |
| 22 | `effective_gas_price` | long | wei, iz receipt-a |
| 23 | `status` | short | 1 uspeh, 0 neuspeh |
| 24 | `contract_address` | string | samo kod kreiranja ugovora |

Particiona kolona `ingest_date` (date) dolazi iz putanje.

**Početni skup (seed),** proveren punim prolazom kroz fajl:

| Svojstvo | Vrednost |
|---|---|
| Fajl | `eth_26501576_26521965.csv`, 2.148.675.506 B |
| Redovi | **5.378.938** transakcija, 0 duplikata `tx_hash` |
| Blokovi | 26.501.576 – 26.521.965 (20.390 brojeva) |
| Bez redova | 21 broj bloka: 26.508.797 je zaista prazan blok; 26.501.636–645 i 26.501.676–685 su izgubljeni pri zaustavljanju extractora na `-size-mb` (paralelni radnici su imali dva batch-a od po 10 blokova u letu) |
| Vreme | 2026-11-26 19:51:11 → 2026-11-29 15:59:11 UTC (4 dana u particiji `day`) |
| Posebno | 25.756 redova sa `value_wei` > `Long.MAX`; 11.010 kreiranja ugovora (prazan `to_address`) |

### 5.2 Transformed – Ethereum transakcije

Putanja `/lake/transformed/ethereum/transactions`, Delta, particija `day`. Kolone prema poglavlju 6.3 tehničke specifikacije, uz `status` i `ingest_date`.

| Kolona | Tip | Kako nastaje |
|---|---|---|
| `tx_hash` | string | `lower(tx_hash)`; ključ za `MERGE` |
| `block_number`, `nonce` | long | iz raw-a |
| `tx_index` | int | iz raw-a |
| `tx_type` | int | cast |
| `status` | short | iz raw-a |
| `ts` | timestamp | `timestamp_seconds(block_timestamp)` |
| `day` | date | `to_date(ts)`; particija |
| `hour_ts` | timestamp | `date_trunc('hour', ts)` |
| `hour_of_day` | int | `hour(ts)` |
| `builder` | string | `lower(miner)` |
| `from_address`, `to_address`, `contract_address` | string | lowercase |
| `value_wei` | decimal(38,0) | iz raw-a |
| `value_eth` | double | cast |
| `gas_limit`, `gas_used` | long | iz raw-a |
| `base_fee_gwei`, `gas_price_gwei`, `effective_gas_price_gwei`, `max_fee_gwei`, `max_priority_fee_gwei` | double | wei kao double / 1e9 |
| `priority_fee_gwei` | double | `(effective_gas_price − base_fee_per_gas) / 1e9`, računato iz wei vrednosti |
| `fee_eth` | double | `gas_used × effective_gas_price / 1e18` |
| `gas_usage_ratio` | double | `try_divide(gas_used, gas_limit)` |
| `method_id` | string | `lower(input_method_id)` |
| `input_size_bytes` | int | iz raw-a |
| `is_failed` | boolean | `status = 0` |
| `tx_category` | string | redom: `contract_creation` (`to_address` je null) → `eth_transfer` (`input_size_bytes = 0`) → `erc20_transfer` (`method_id = 0xa9059cbb`) → `contract_call` |
| `value_class` | string | `0` (tačno `value_wei = 0`), `<0.1`, `0.1-1`, `1-10`, `10-100`, `100+` ETH |
| `ingest_date` | date | iz raw particije; poreklo reda (lineage) |

### 5.3 Raw – Binance (`raw/binance/trades` i `raw/binance/book`, ista struktura)

| Kolona | Tip | Značenje |
|---|---|---|
| `value` | string | originalna poruka (JSON) tačno kako je u Kafki; producer je dodao samo `ingest_ts` |
| `key` | string | Kafka ključ (simbol, `ETHUSDT`) |
| `topic` | string | `binance.ethusdt.trades` ili `binance.ethusdt.book` |
| `kafka_partition` | int | |
| `kafka_offset` | long | zajedno sa particijom jedinstveno određuje poruku |
| `kafka_ts` | timestamp | vreme Kafka zapisa |
| `date` | date | `to_date(kafka_ts)`; particija |

Svojstva tabele: `delta.appendOnly=true`, `delta.deletedFileRetentionDuration=interval 30 days`. Tabela se pravi (`DeltaTable.createIfNotExists`) pre prvog upisa, jer streaming upis ne može da postavi svojstva. Sve trgovine imaju isti Kafka ključ (`ETHUSDT`), pa završavaju u particiji 0 topica (redosled je očuvan; ostale particije su rezerva za više simbola).

### 5.4 Transformed – Binance

`transformed/binance/trades` (particija `day`):

| Kolona | Tip | Izvor u poruci |
|---|---|---|
| `trade_id` | long | `t` |
| `price` | double | `try_cast(p)` |
| `qty` | double | `try_cast(q)` (ETH) |
| `is_sell` | boolean | `m` (kupac je maker → agresor je prodavac) |
| `event_time` | timestamp | `T` (vreme trgovine, ms) |
| `ingest_time` | timestamp | `ingest_ts` (producer) |
| `kafka_ts` | timestamp | Kafka |
| `quote_qty` | double | `price × qty` (USDT) |
| `day` | date | `to_date(event_time)` |

`transformed/binance/book` (particija `day`):

| Kolona | Tip | Izvor u poruci |
|---|---|---|
| `update_id` | long | `u` |
| `bid`, `bid_qty` | double | `b`, `B` |
| `ask`, `ask_qty` | double | `a`, `A` |
| `book_time` | timestamp | `ingest_ts` (bookTicker nema svoje vreme događaja) |
| `kafka_ts` | timestamp | Kafka |
| `mid` | double | `(bid + ask) / 2` |
| `spread` | double | `ask − bid` |
| `spread_bps` | double | `try_divide(spread × 10⁴, mid)` |
| `day` | date | `to_date(book_time)` |

Redovi bez ključnih polja (`trade_id`, `price`, `qty`, odnosno `bid`, `ask`) ne ulaze u transformed; ostaju u raw arhivi.

**Ključevi koji se razlikuju samo po veličini slova.** Binance poruke imaju parove `t`/`T`, `m`/`M`, `b`/`B`, `a`/`A`. Spark podrazumevano ne razlikuje velika i mala slova u imenima kolona, pa bi `col("t")` bio dvosmislen. Zato se poruka prvo parsira u strukturu (`from_json`), a zatim se struktura kastuje **po poziciji** u strukturu sa novim imenima (`t` → `trade_id`, `T` → `trade_ms`, `b` → `bid_s`, `B` → `bid_qty_s`…).

## 6. Checkpoint-i

```
hdfs://namenode:8020/checkpoints/stream/
├── raw_trades_v1/
├── raw_book_v1/
├── transformed_trades_v1/
├── transformed_book_v1/
└── trades_1m_es_v1/          (ima i state/: stanje prozora)
```

- Svaki upit ima svoj direktorijum: `offsets/` (šta batch treba da pročita), `commits/` (šta je završeno), `metadata`, `sources/`, a stateful upiti i `state/`.
- Spark offsete Kafke čuva u checkpoint-u, ne u consumer group-i. Posle restarta upit nastavlja tačno odakle je stao; Delta sink je idempotentan, pa ponovljeni batch ne pravi duplikate.
- Sufiks `_v1`: kada se upit promeni tako da stari checkpoint više ne odgovara (druga agregacija, drugi ključ stanja), pravi se `_v2`, a stari ostaje za istragu. Checkpoint se ne briše ručno.
- `failOnDataLoss=false`: ako je aplikacija bila ugašena duže od Kafka retencije (72 h), upit nastavlja od najstarije dostupne poruke umesto da padne; rupa se vidi u raw arhivi po `kafka_offset`.
- Provereno: posle `docker compose restart stream-app` raw je nastavio bez rupa i bez duplikata (offseti neprekidni, 71.809 → 72.988 redova); isto je važilo i kroz ponavljane restarte dok je ES bio nedostupan. Iz tog perioda je ostalo šest praznih `offsets/.tmp` fajlova; Spark ih ignoriše.

## 7. Ponovna obrada (replay) i obnova

| Situacija | Postupak |
|---|---|
| Greška u transformaciji (novi kod) | Ispraviti `02_transform.py` i pokrenuti `--rebuild`: tabela se piše ponovo iz cele raw zone, kao nova Delta verzija; stare verzije ostaju dostupne 30 dana |
| Ponoviti jedno učitavanje | `02_transform.py --ingest-date <datum>` (može se ponoviti više puta; MERGE ne pravi duplikate) |
| Zadatak `transform` u DAG-u pao i posle ponovnih pokušaja | U Airflow-u "Clear" na tom zadatku (ponovo se izvršava za isti `ingest_date`), ili ručno `--ingest-date`. Vodeni žig je već pomeren posle `ingest_raw`, pa sledeći run ne preuzima iste blokove ponovo |
| Vratiti tabelu na staru verziju | `RESTORE TABLE delta.\`<putanja>\` TO VERSION AS OF <n>` |
| Uporediti verzije | `DESCRIBE HISTORY delta.\`<putanja>\``, čitanje sa `versionAsOf` / `timestampAsOf` |
| Rupa u Ethereum opsegu | Preuzeti nedostajuće blokove extractorom u `eth_<start>_<end>.csv` i pokrenuti DAG u `seed` režimu; MERGE ubacuje samo nove transakcije |
| Obnova Binance transformed tabela | Novi checkpoint (`transformed_trades_v2`) i prazna ciljna tabela: upit ponovo pročita celu raw arhivu; ili paketno iste funkcije `parse_trades`/`parse_book` nad raw tabelom |

Komande (pokreću se u `spark-master` kontejneru):

```bash
# ponovo izgradi transformed iz cele raw zone
docker exec spark-master /opt/spark/bin/spark-submit \
  --py-files /opt/etherflow/jobs/common.py \
  /opt/etherflow/jobs/batch/02_transform.py --rebuild

# istorija i time travel (interaktivno, lokalni režim da ne zauzima jezgra klastera)
docker exec -it spark-master /opt/spark/bin/pyspark --master 'local[2]'
>>> p = "hdfs://namenode:8020/lake/transformed/ethereum/transactions"
>>> spark.sql(f"DESCRIBE HISTORY delta.`{p}`").select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
>>> spark.read.format("delta").option("versionAsOf", 0).load(p).count()
```

## 8. Curated zona (KT3)

Curated se puni u KT3 poslom `04_curated.py`, kao poslednjim korakom DAG-a. Planirani sadržaj (Delta tabele u `/lake/curated/ethereum/`):

- `q01_gas_by_hour` … `q12_contract_creation`: rezultati 12 paketnih upita sa window funkcijama;
- `gas_profile_by_hour`: prosečan gas i cena gasa po satu u danu i kategoriji transakcije (za S3);
- `onchain_activity_by_hour`: prosečan broj transakcija po satu u danu i tercil aktivnosti (za S5).

Profili su Delta tabele namerno: kada je statička strana spajanja tok-paket Delta tabela, Spark pri svakom mikro-batch-u koristi njenu poslednju verziju, pa S3 i S5 vide nove profile posle noćnog DAG-a bez restarta streaming aplikacije (provereno u lokalnom testu na Spark 4.1.4; obična Parquet statička strana se ne osvežava).
Rezultati se indeksiraju u Elasticsearch (`batch-*` i `stream-*` indeksi) i prikazuju u Kibani.

## 9. Stanje posle prvog punjenja (izmereno 17–18. 12. 2026.)

**Ethereum (seed run `seed__eth_26501576_26521965`, zatim demo run `demo__incremental_50` sa `max_blocks=50`):**

| Metrika | Vrednost |
|---|---|
| Raw fajl seed-a | `/lake/raw/ethereum/transactions/ingest_date=2026-12-17/eth_26501576_26521965.csv`, 2.148.675.506 B, 17 HDFS blokova, replikacija 2, `fsck` HEALTHY |
| Manifest | `sha256` u manifestu jednak `shasum` originalnog fajla |
| Transformed posle seed-a | v0 `WRITE`: 5.378.938 redova, 4 fajla (po jedan za dan 2026-11-26 … 2026-11-29), 616 MB sa zstd |
| CHECK ograničenja | v1 i v2 `ADD CONSTRAINT` (`required_fields`, `gas_used_le_limit`); protokol reader 1 / writer 3 |
| Demo učitavanje | blokovi 26.521.966–26.522.015 (50 blokova, 12.571 transakcija, 4,8 MB), raw `ingest_date=2026-12-18`; v3 `MERGE` ubacio 12.571 → 5.391.509 redova, 5 fajlova |
| Ponovljen `02_transform --ingest-date 2026-12-18` | `MERGE inserted 0 rows … still at v3`, broj redova 5.391.509 |
| Time travel | `VERSION AS OF 0` = 5.378.938 redova |
| `03_quality` | PASSED; upozorenje: 21 broj bloka bez redova (26501636–26501645, 26501676–26501685, 26508797) |
| `hdfs dfs -du -h` (logički / sa replikama) | raw 2,0 G / 4,0 G; transformed 589,1 M / 1,2 G; curated 0; `/lake` HEALTHY, 0 blokova sa manjkom replika |

**Binance (stanje u 00:43 UTC, ~32 min posle starta toka):**

| Metrika | Vrednost |
|---|---|
| Ulaz | trades ≈ 22,5 poruka/s (~1.350/min), book 0,95/s (proređen na ~1/s) |
| `raw/binance/trades` | 84.247 redova, 0 duplikata, Kafka offseti neprekidni 0 … 84.246 |
| `raw/binance/book` | 1.848 redova |
| `transformed/binance/trades` | 83.030 redova, 0 duplikata `trade_id` (zaostaje jedan trigger za raw; do poslednje obrađene verzije raw i transformed se tačno poklapaju) |
| `transformed/binance/book` | 1.790 redova |
| Fajlovi | jedan Parquet fajl po triggeru (24 po tabeli); `fsck`: 142 fajla pod `raw/binance` i 136 pod `transformed/binance` (podaci i `_delta_log`), replikacija 2,0, HEALTHY |
| Checkpoint-i | 5 direktorijuma u `/checkpoints/stream/` |
| Elasticsearch `stream-trades-1m` | 38 dokumenata za 00:11–00:48, jedinstveni, bez rupa; `window_start` mapiran kao `date` |
