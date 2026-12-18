# KT2 – scenario odbrane (10 minuta)

Cilj: pokazati da je arhitektura projektovana po sesiji projektovanja, da su **sve komponente u kontejnerima i povezane**, da je data lake definisan i da se primarni skup **automatski** učitava.
Sve komande se pokreću iz korena repozitorijuma.

## Memorija – najveći rizik odbrane

Izmereno na Docker VM-u od ~7,8 GB: Kibana sama traži ~1,8 GB pri startu i ne staje uz profil `stream`; kernel je dva puta ubio Elasticsearch (OOM) kada su uz tok radili dodatni Spark poslovi.
Sa tokom u radu: `stream-app` ~870 MB, workeri ~820–860 MB, Elasticsearch ~1,5 GB, Kafka ~500 MB.

- **Plan A (preporučeno):** Docker Desktop → Settings → Resources → Memory **≥ 12 GB** (16 GB udobno). Svi profili rade istovremeno; scenario ispod ide redom.
- **Plan B (~8 GB):** batch i tok se prikazuju odvojeno (prvo tok, pa batch), Kibana samo uz batch deo (prikazuje dokumente koje je tok ranije upisao). Nikad ne pokretati dodatni `spark-submit` dok radi profil `stream`. Komande su u odeljku "Plan B".

## Pre odbrane

### Dan ranije

- [ ] Memorija podešena (Plan A) ili Plan B uvežban.
- [ ] Slike su izgrađene (jar-ovi su u Spark slici, pa demo radi i bez interneta, osim extractora i producer-a):
  ```bash
  docker compose --profile stream --profile batch --profile tools build
  ```
- [ ] `docker compose --profile stream --profile batch --profile tools config -q` ne javlja grešku.
- [ ] Seed je prošao (run `seed__eth_26501576_26521965` je zelen) i vodeni žig postoji (`eth_last_block`).
- [ ] DAG `eth_batch_pipeline` je **pauziran** (namerno: zakazani run u 02:00 UTC bi preuzimao 7.200 blokova na slabom VM-u). Na odbrani se otpauzira (vidi 0:00).
- [ ] U Kibani postoji data view `stream-trades-1m` (vremensko polje `window_start`). Ako ne postoji:
  ```bash
  curl -X POST 127.0.0.1:5601/api/data_views/data_view -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
    -d '{"data_view":{"id":"stream-trades-1m","title":"stream-trades-1m","name":"stream-trades-1m","timeFieldName":"window_start"},"override":true}'
  ```
- [ ] Generalna proba celog scenarija sa satom u ruci.
- [ ] Snimci ekrana uspešnog DAG run-a, Spark UI-ja, HDFS-a i Kibane (rezerva ako nešto zakaže uživo).

### 15 minuta pre početka (Plan A)

```bash
# ugasi kontejnere drugih projekata (oslobađa memoriju), pa podigni sve profile
docker compose --profile stream --profile batch --profile tools up -d
docker compose --profile stream --profile batch --profile tools ps -a
```

- [ ] 20 servisa: svi `healthy`; jednokratni `hdfs-init`, `kafka-init` i `airflow-init` su `Exited (0)`.
- [ ] `stream-app` radi bar 5 minuta (prvi dokument u ES stiže tek posle prozora od 1 min + watermark 30 s + trigger 30 s).
- [ ] `curl -s 'localhost:9200/_cat/indices/stream-*?v'` pokazuje `stream-trades-1m` (status `green`) sa rastućim `docs.count`.
- [ ] Airflow nema aktivan run (`max_active_runs=1`: novi run bi čekao u redu).
- [ ] Otvoreni tabovi: `docs/design-session.md`, `docs/architecture.png`, `docs/data-lake.md`, Airflow, Spark master, HDFS, Kafka UI, Spark UI toka, Kibana.
- [ ] Terminal sa komandama iz ovog dokumenta, uvećan font.

| UI | Adresa |
|---|---|
| Airflow | http://localhost:8080 |
| Spark master | http://localhost:8088 |
| Spark UI batch posla (dok radi) | http://localhost:4040 |
| Spark UI toka (`stream-app`) | http://localhost:4041 |
| HDFS NameNode | http://localhost:9870 |
| Kafka UI | http://localhost:8085 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |

## Scenario

### 0:00 – pokreni DAG (radi u pozadini dok pričaš)

```bash
docker compose --profile batch exec airflow-apiserver airflow dags unpause eth_batch_pipeline
docker compose --profile batch exec airflow-apiserver \
  airflow dags trigger eth_batch_pipeline --conf '{"mode": "incremental", "max_blocks": 50}'
```

Ili u UI-ju: prekidač za pauzu, pa **Trigger** → `mode = incremental`, `max_blocks = 50`.
Posle otpauziranja pogledaj Grid: ako je krenuo i zakazani run (7.200 blokova), označi ga kao failed da ne zauzme mesto demo run-u.
Na generalnoj probi ceo demo run je trajao **49 s** (50 blokova, 12.571 transakcija, 4,8 MB).

### 0:00–1:30 – sesija projektovanja ([`design-session.md`](design-session.md))

- Otkrivanje: bolne tačke persona (Marko preplaćuje gas i kasno reaguje; Jelena mora da nađe koncentraciju, botove, manipulaciju i da ponovi svaki broj), postojeći extractor i 2 GB CSV.
- Upitnik: tri odgovora koja su najviše suzila izbor (bez oblaka i jedan arm64 laptop; raznovrsnost + brzina; tehnički korisnici → lakehouse).
- Promene od KT1: sopstveni extractor umesto BigQuery-ja, Binance umesto CoinGecko-a, **Elasticsearch + Kibana umesto Citus + Metabase**, Delta umesto čistog Parquet-a.

### 1:30–3:00 – dijagram ([`architecture.png`](architecture.png))

- Paketna traka: Airflow → `ethcsv` → landing → Spark (`docker exec spark-submit`) → raw (bajt-kopija + manifest) → transformed (Delta, MERGE) → provera kvaliteta → (KT3: curated → ES).
- Traka toka: Binance → producer (`ingest_ts`) → Kafka → `stream-app`: raw arhiva (append-only Delta) → transformed (iz raw arhive, bronze → silver); brza putanja Kafka → `stream-trades-1m` u ES → Kibana.
- Spajanja u KT3: tok-tok (trades + bookTicker, S4), tok-paket (Delta profili, S3/S5).

### 3:00–4:30 – kontejneri (`compose.yaml`, `.env.example`)

- Profili: jezgro (HDFS, Spark, ES, Kibana), `stream` (Kafka, producer, `stream-app`), `batch` (Airflow), `tools` (extractor, Kafka UI).
- Verzije fiksirane u `.env.example`; `${VAR:?}` odbija start bez `.env`; zajednički Fernet ključ za Airflow.
- Healthcheck-ovi i `depends_on: condition: service_healthy / service_completed_successfully`; `stream-app` ima healthcheck na heartbeat fajl.
- Portovi samo na `127.0.0.1`; ne-root korisnici; multi-stage extractor (`scratch`, 9 MB); sopstvena multi-arch Hadoop slika.
- `docker.sock` u Airflow-u: svesno prihvaćen kompromis (predavanje 02, s.77) – drajver radi u Spark slici, nema neusklađenosti Python verzija.

```bash
docker compose --profile stream --profile batch --profile tools ps -a
```

### 4:30–6:30 – paketni tok

1. **Airflow**: run je zelen. Graf: `compute_range → extract_eth → ingest_raw → save_last_block → transform → quality_check`, uz `cleanup_landing`.
   - Log `compute_range`: `watermark=… finalized_head=… lag_after_run=…` (ide se samo do finalizovanog bloka).
   - Log `extract_eth`: `GOTOVO … 50 blokova`, izlazni kod 0.
   - Log `transform`: `commit vN MERGE: {… numTargetRowsInserted …}` i `table rows: …` (na probi: v3, 12.571 ubačeno, 5.391.509 ukupno).
   - Log `quality_check`: metrike, upozorenje o 21 bloku bez transakcija (prazan blok i 20 izgubljenih u seed-u) i `PASSED`.
2. **Spark master** (:8088): `etherflow-stream` drži 2 jezgra; završene aplikacije `ETH-02-Transform` i `ETH-03-Quality` su dobile druga 2. `ingest_raw` radi kao `local[1]` (samo kopira fajl), pa se ne vidi ovde.
3. **HDFS** (:9870) → Utilities → Browse the file system → `/lake/raw/ethereum/transactions/ingest_date=<danas>/`: fajl `eth_<start>_<end>.csv` sa **replication 2** i manifest.

```bash
docker compose exec namenode hdfs dfs -ls -R /lake/raw/ethereum/transactions
docker compose exec namenode hdfs dfs -cat \
  "/lake/raw/ethereum/transactions/ingest_date=$(date -u +%F)/_manifest_*.json"
docker compose exec namenode hdfs dfs -ls /lake/transformed/ethereum/transactions/_delta_log | tail -4
```

Ako ima vremena, idempotentnost: Airflow → isti run → zadatak `transform` → **Clear**. Log kaže `MERGE inserted 0 rows … (still at vN)`: nema novog commit-a ni novih redova.
Na ~8 GB ovo pokreni samo dok je tok ugašen (Plan B), jer je to dodatni Spark posao.

### 6:30–8:30 – tok

```bash
docker compose --profile stream logs --tail 3 producer     # "sent N messages"
```

1. **Kafka UI** (:8085) → Topics → `binance.ethusdt.trades` → Messages: JSON sa `ingest_ts`. Topic ima 3 particije i retenciju 72 h; sve poruke imaju ključ `ETHUSDT`, pa su u particiji 0. Ulaz je ~22 trgovine u sekundi i ~1 bookTicker snimak u sekundi.
2. **Spark UI toka** (:4041) → Structured Streaming: pet aktivnih upita `raw_trades`, `raw_book` (iz Kafke), `transformed_trades`, `transformed_book` (iz raw Delta arhive), `trades_1m_es` (iz Kafke, ka ES).
3. Lake raste svakog minuta:
   ```bash
   docker compose exec namenode hdfs dfs -count \
     /lake/raw/binance/trades /lake/transformed/binance/trades /checkpoints/stream
   ```
4. Elasticsearch:
   ```bash
   curl -s 'localhost:9200/_cat/indices/stream-*?v'
   curl -s 'localhost:9200/stream-trades-1m/_search?size=1&sort=window_start:desc' | python3 -m json.tool
   ```
5. **Kibana** (:5601) → Discover → data view `stream-trades-1m`: jedan dokument po minuti (OHLC, VWAP, volumen, prodajni volumen, broj trgovina). ID dokumenta je početak prozora, pa ponovljeni batch prepisuje isti dokument (provereno: ponovna izgradnja svih sveća iz Kafke nije promenila broj dokumenata).

### 8:30–10:00 – zone i plan za KT3 ([`data-lake.md`](data-lake.md))

- Tabela zona: putanja, format, particija, ko piše, pravila (raw nepromenljiv i append-only, MERGE, CHECK ograničenja, zadržavanje 30 dana, sažimanje zatvorenih dana).
- Ponovna obrada: `02_transform --rebuild`, time travel (`VERSION AS OF 0` = 5.378.938 redova).
- KT3: Q1–Q12 i profili u curated, S1–S5 u `stream_app`, Kibana dashboardi za Marka i Jelenu.
- Pitanja.

## Plan B (~8 GB): batch i tok odvojeno

Redosled se menja: prvo tok (zagrejan pre početka), pa batch sa Kibanom.

```bash
# pre početka: jezgro bez Kibane + tok (bar 5 min pre odbrane)
docker compose up -d && docker compose stop kibana
docker compose --profile stream up -d

# u 4:30 – prikaži tok (scenario 6:30–8:30 bez Kibane; ES preko curl-a;
#          Kafka UI samo ako ima memorije: docker compose --profile stream --profile tools up -d kafka-ui)

# zatim prebaci na batch (~1–2 min, dok pričaš o zonama)
docker compose --profile stream --profile tools stop kafka-ui stream-app producer kafka
docker compose --profile batch up -d
docker compose start kibana
docker compose --profile batch exec airflow-apiserver airflow dags unpause eth_batch_pipeline
docker compose --profile batch exec airflow-apiserver \
  airflow dags trigger eth_batch_pipeline --conf '{"mode": "incremental", "max_blocks": 50}'
# → scenario 4:30–6:30 i Kibana Discover nad dokumentima koje je tok upisao ranije
```

Dok je profil `stream` ugašen, producer ne prima Binance poruke; posle ponovnog starta tok nastavlja od checkpoint-a.

## Ako nešto ne radi

| Problem | Šta uraditi |
|---|---|
| Servis nije `healthy` | `docker compose --profile <profil> logs --tail 50 <servis>`, pa `docker compose --profile <profil> restart <servis>` |
| `Exited (137)` / OOM | Premalo memorije. Elasticsearch se sam vraća (`restart: unless-stopped`); dok ga nema, `stream-app` i dalje piše u lake, a propuštene sveće dopiše kad se ES vrati. Pređi na Plan B |
| DAG run čeka (`queued`) | Drugi run je aktivan (`max_active_runs=1`), npr. zakazani sa 7.200 blokova. Označi ga kao failed (zadaci se prekidaju, `trap` gasi Spark drajver), pa pokreni demo run |
| DAG se ne pokreće posle Trigger-a | DAG je pauziran: `airflow dags unpause eth_batch_pipeline` |
| Extractor ne može do RPC-a (429, nema mreže) | Zadatak pada sa izlaznim kodom ≠ 0 i ponavlja se. Rezerva: prikaži seed run i na njemu **Clear** zadatka `transform` (ne treba RPC; pokazuje idempotentnost) |
| Producer ne dobija poruke (HTTP 451, nema mreže) | Kafka čuva poruke 72 h, a raw/transformed tabele i ES dokumenti od ranije postoje; prikaži njih |
| Nema dokumenata u `stream-trades-1m` | Sačekaj 2 minuta posle starta `stream-app`; `docker compose --profile stream logs --tail 50 stream-app` (poruka "Elasticsearch unreachable" znači da čeka ES) |
| Kibana nema data view | `curl` iz odeljka "Dan ranije" |
| `--profile tools up` javlja "depends on undefined service kafka" | Kafka UI zavisi od Kafke: `docker compose --profile stream --profile tools up -d kafka-ui` |
| Spark UI :4040 se ne otvara | Batch posao je već završen; UI postoji samo dok drajver radi. Završene aplikacije su na :8088 |
| Ništa od navedenog | Snimci ekrana iz generalne probe i objašnjenje dizajna; "to je planirano ovako: …" je legitiman odgovor na KT2 |

## Posle odbrane

```bash
docker compose --profile batch exec airflow-apiserver airflow dags pause eth_batch_pipeline   # bez noćnog run-a od 7.200 blokova
docker compose --profile stream --profile batch --profile tools stop                          # podaci ostaju u volumenima
```

Nikad `down -v` pre nego što je sve predato: briše HDFS, Kafka, ES i Airflow volumene.
