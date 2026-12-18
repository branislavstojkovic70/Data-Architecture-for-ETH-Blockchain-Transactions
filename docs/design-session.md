# Sesija projektovanja arhitekture – EtherFlow

Ovaj dokument beleži sesiju projektovanja arhitekture (architecture design session, ADS) po predavanju 01 (s.107–116), koje se oslanja na J. Serra, *Deciphering Data Architectures*, pogl. 3.
Redosled je onaj sa predavanja: prvo **otkrivanje** (discovery), zatim **upitnik** (okvir, podaci, upotreba, ograničenja) sa posledicom svakog odgovora po arhitekturu, pa tek onda **izbor arhitekture i proizvoda** i **dnevnik odluka**.

Projekat je samostalan, pa su uloge raspodeljene ovako: "klijent" su persone Marko i Jelena (njihove potrebe) i specifikacija predmeta (obavezni zahtevi); projektant je autor.
Rezultat sesije je dijagram u [`architecture.md`](architecture.md), definicija zona u [`data-lake.md`](data-lake.md) i ovaj dokument.

---

## 1. Otkrivanje (discovery)

### 1.1 Trenutni izazovi persona (pain points)

| Persona | Izazov | Pitanja koja iz njega slede |
|---|---|---|
| **Marko Petrović (31), DeFi trejder** | Preplaćuje gas u špicu | Q1, Q2, Q4, Q5 |
| | Ne zna koliku napojnicu (priority fee) da da | Q3 |
| | Kasno reaguje na nagle pokrete cene i pritisak velikih prodavaca | S1, S2 |
| | Ne zna koliko ga transakcija trenutno košta u USD | S3 |
| **Jelena Marković (38), risk i compliance** | Mora brzo da nađe adrese koje nose najveći deo volumena | Q6, Q9 |
| | Prati koje ugovore mreža koristi, gde korisnici gube novac na neuspešnim transakcijama | Q7, Q8, Q12 |
| | Prepoznaje botove i koncentraciju moći nad blokovima | Q10, Q11 |
| | Rano uočava manipulaciju tržištem i likvidnosni stres | S4, S5 |
| | Piše nedeljne izveštaje za upravu i regulatora, mora da ponovi i objasni svaki broj | zahtev za reviziju (audit) i ponovljivost |

### 1.2 Postojeća tehnologija i podaci

- **Sopstveni Go extractor `ethcsv`**: preuzima blokove i receipts preko JSON-RPC-a (`eth_getBlockByNumber`, `eth_getBlockReceipts`) paralelnim batch zahtevima i piše CSV sa 24 kolone.
- **Već preuzet skup**: `eth_transactions.csv`, 2,15 GB, 5.378.938 transakcija, blokovi 26.501.576–26.521.965 (2026-11-26 → 2026-11-29 UTC).
- **Stari prototip** (`big-data-system/`): `bde2020` slike (Spark 3.0, Hadoop 3.2, samo amd64, više se ne održavaju), poslovi za BigQuery šemu, "raw" zona je zapravo već transformisan Parquet particionisan po broju bloka. Ne može se nadograditi; zamenjen je, a ostaje u git istoriji.
- **Hardver**: jedan MacBook (Apple Silicon, arm64), Docker Desktop sa ograničenom memorijom (trenutno ~8 GB, može se podići na ≥ 12 GB).

### 1.3 Odluke donete pre sesije

- Dva izvora različitog porekla: Ethereum mainnet (istorija, paketno) i Binance javni WebSocket (tok). Prikazano na KT1.
- 12 paketnih i 5 pitanja nad tokom (KT1).
- KT1 prezentacija je navela komponente HDFS, Spark, Kafka, Airflow, Elasticsearch/Kibana i Citus/Metabase. Sesija je mogla da ih menja uz obrazloženje (poglavlje 9).

### 1.4 Slučajevi korišćenja (sada i kasnije)

- **Sada (KT2):** automatsko učitavanje istorije u lake, trajno arhiviranje toka, jedan prikaz toka u Elasticsearch-u.
- **KT3:** 12 upita sa window funkcijama, 5 obrada toka sa prozorima i spajanjima, dashboardi za obe persone.
- **Kasnije:** više simbola na berzi, duža istorija (nedeljni izveštaji), alarmi.

---

## 2. Upitnik

Za svaki odgovor je zapisana posledica po arhitekturu. Oznaka **★** znači da je taj odgovor najviše suzio izbor (vidi poglavlje 3).

### 2.1 Okvir projekta (scope)

| Pitanje | Odgovor | Posledica po arhitekturu |
|---|---|---|
| Da li se koristi oblak? | **Ne.** Sve radi lokalno, besplatno ★ | Samo open-source proizvodi koji se mogu hostovati sami, u kontejnerima, jednim `compose.yaml`; nema upravljanih servisa (S3, Databricks, MSK) |
| Nova arhitektura ili migracija? | Nova; stari prototip se ne migrira | Nema plana prelaska; čista struktura repozitorijuma u korenu; stari kod ostaje samo u istoriji |
| Koje veštine imaju inženjeri? | Python, Go, SQL, osnovni Docker | PySpark i Spark SQL za obradu; Go extractor ostaje; Python producer |
| Koliki je budžet? | 0 € | Javni RPC čvor (sa ograničenjem brzine) i javni Binance tok bez ključa; zbog ograničenog RAM-a profili u compose-u |
| Koji je rok? | Nedelje do KT2 i KT3 ★ | Samo proizvodi čiji konektori postoje danas: Spark 4.1.4 (ne 4.2, za koju još nema Elasticsearch konektora); ništa u pretpregledu |
| Da li su prihvatljivi alati otvorenog koda i u pretpregledu? | Open source da; pretpregled ne | Izbegnute nove funkcije (Spark Real-Time Mode, Iceberg REST katalog u SeaweedFS-u) |

### 2.2 Podaci (data)

| Pitanje | Odgovor | Posledica po arhitekturu |
|---|---|---|
| Nerelacioni podaci (raznovrsnost)? | **Da**: CSV sa 24 kolone i JSON događaji sa berze ★ | Potreban je **data lake** sa zonama; raw čuva originalne formate |
| Koliko podataka (obim)? | 2,15 GB početno; ~7.200 blokova ≈ 0,75 GB dnevno | Struktura direktorijuma po izvoru i datumu; kolonski format sa kompresijom u transformed zoni; particija po danu (ne po bloku: previše malih fajlova) |
| Postoje li tokovi (brzina)? | **Da**: desetine poruka u sekundi ★ | Proizvodi za tokove: Kafka kao tampon i Spark Structured Streaming |
| Koliko se uvozi dnevno? | ~0,75 GB; zaostatak od seed-a do vrha lanca ~131.000 blokova ≈ 13,8 GB | Inkrementalno učitavanje sa ograničenjem po pokretanju (`max_blocks`, podrazumevano 7.200 ≈ jedan dan ≈ 12–15 min); paralelni RPC batch zahtevi |
| Gde su izvori? | Javni internet API-ji; lake je lokalan | Lanac obrade povlači podatke sa interneta; ponovni pokušaji, backoff i reconnect su obavezni |
| Da li je premeštanje podataka izazov? | Da: RPC ograničenje brzine (HTTP 429), Binance prekida vezu posle 24 h | Extractor ponavlja zahteve sa backoff-om i (posle ispravke) završava sa greškom ako opseg nije kompletan; producer se ponovo povezuje; Kafka čuva poruke 72 h |

### 2.3 Upotreba podataka (usage)

| Pitanje | Odgovor | Posledica po arhitekturu |
|---|---|---|
| Dashboardi i/ili ad hoc upiti? | Dashboardi za obe persone; ad hoc analize autora | Skladište za brze agregacije (Elasticsearch) + lake za ad hoc (Spark SQL nad Delta tabelama) |
| Paketni i/ili interaktivni upiti? | Paketni jednom dnevno; interaktivni samo kroz dashboard | Spark batch noću; unapred izračunati rezultati u curated zoni; serving sloj ne mora da radi spajanja ni window funkcije |
| Koliko brzo? SLA? | Alarm toka najkasnije trajanje prozora + 30 s (QA4); paketni rezultati do jutra | Mikro-batch obrada je dovoljna; nije potreban drugi motor (Flink) |
| Prediktivna analitika / ML? | Ne | Gold sloj su agregati, ne skupovi obeležja (features) |
| Broj istovremenih korisnika? | 1–2 | Elasticsearch sa jednim čvorom i besplatna Kibana su dovoljni |
| Veštine krajnjih korisnika? | Tehnički pismeni (bivši developer, analitičarka sa SQL iskustvom) ★ | Po predavanju: tehnički korisnici → **jezersko skladište** (lakehouse); Delta Lake nad HDFS-om |

### 2.4 Zahtevi i ograničenja (constraints)

| Pitanje | Odgovor | Posledica po arhitekturu |
|---|---|---|
| Visoka dostupnost, oporavak (RTO/RPO)? | Nije potrebna visoka dostupnost; RTO = restart kontejnera; RPO: batch 0 (raw je nepromenljiv), tok do 72 h (Kafka retencija) | Jedan NameNode i jedan Kafka broker (svesno); HDFS replikacija 2 za otkaz datanode-a; sve se može ponovo izračunati iz raw zone |
| Pristup 24/7? | Ne (laptop spava) | Tok je servis koji se sam podiže (`restart: unless-stopped`) i nastavlja od checkpoint-a; batch nastavlja od vodenog žiga |
| Bezbednost, suverenitet, lični podaci? | Javni podaci, bez PII (adrese su pseudonimi) | Bezbednost ES-a i HDFS dozvole isključene; svi portovi samo na `127.0.0.1`; `docker.sock` u Airflow-u svesno prihvaćen |
| Upravljanje matičnim podacima (MDM)? | Ne | – |
| Trenutni tehnički izazovi? | Malo RAM-a, arm64 procesor, mrtve `bde2020` slike, javni RPC sa ograničenjem ★ | Nativne arm64 slike (sopstvena Hadoop slika), profili u compose-u, podela resursa u Spark-u, ograničenje broja blokova po pokretanju |

---

## 3. Koji odgovori su najviše suzili izbor

1. **Bez oblaka, budžet 0, jedan laptop sa arm64 procesorom.** Isključuje upravljane servise i sve što je teško (Druid: 8 kontejnera, ≥ 6 GB, samo amd64; ClickHouse ≥ 8 GB) ili emulirano. Uvodi profile u compose-u i sopstvenu Hadoop sliku.
2. **Raznovrsnost + brzina.** CSV i JSON → data lake sa zonama; tok desetina poruka u sekundi → Kafka + Structured Streaming. Zajedno daju Lambda-sličan raspored: paketni sloj, sloj brzine i serving sloj.
3. **Tehnički korisnici.** Lakehouse (Delta) umesto relacionog skladišta sa zvezdastom šemom.
4. **Kratak rok.** Biraju se verzije čiji konektori već postoje: Spark 4.1.4 je najnovija verzija sa Elasticsearch konektorom (`elasticsearch-spark-41_2.13:9.6.0`) i Delta Lake-om (`delta-spark_4.1_2.13:4.5.0`).
5. **Javni RPC sa ograničenjem brzine.** Inkrementalno učitavanje sa ograničenjem po pokretanju i strogim izlaznim kodom extractora.

## 4. Otvorena pitanja

| Pitanje | Ko bi odgovorio | Trenutna pretpostavka |
|---|---|---|
| Da li Elasticsearch + Kibana zadovoljava "odredišno skladište pogodno za analitičke upite" iz specifikacije, umesto Citus + Metabase sa KT1? | Asistent / profesor (konsultacije pred KT2) | Da: curated zona drži unapred izračunate rezultate window funkcija, ES ih samo služi; Citus se može dodati kao još jedan sink bez izmene ostatka |
| Koliko dana istorije treba za Q7 (promena ranga dan za danom) i nedeljne izveštaje? | Jelena (vlasnik zahteva) | Bar 7 dana; DAG dopunjava istoriju po 7.200 blokova po pokretanju |
| Pragovi za S4 (spread i volumen) i `WHALE_QTY` za S2? | Jelena i Marko, uz podatke iz prvog dana toka | Kalibracija na 95. percentil prvog dana (KT3) |
| Da li je javni RPC dovoljno pouzdan za dnevni inkrement? | Merenje u radu | Da uz ponovne pokušaje; rezervno besplatan Alchemy ili Infura ključ (`ETH_RPC_URL`) |
| Da li je "alarm" u indeksu i na dashboardu dovoljan Marku? | Marko | Da za projekat (besplatna Kibana šalje alarme samo u indeks ili log); Grafana je opcija za obaveštenja |
| Koliko memorije će Docker imati na odbrani? | Autor (hardver) | Izmereno na VM-u od ~7,8 GB: Kibana sama traži ~1,8 GB pri startu i ne staje uz profil `stream`, a kernel je dva puta ubio Elasticsearch kada su uz tok radili dodatni Spark poslovi. Cilj ≥ 12 GB (16 GB udobno); inače batch i tok odvojeno |

## 5. Ciljevi po prioritetu

1. **G1 – Sve komponente su u kontejnerima i povezane od početka do kraja.** Svaka komponenta dodiruje prave podatke već u KT2 (ocena KT2: "dijagram i kontejnerizovani moduli").
2. **G2 – Automatsko, idempotentno i ponovljivo učitavanje** primarnog skupa u raw, pa u transformed zonu, sa proverom kvaliteta.
3. **G3 – Tok se trajno arhivira u lake**, uz jedan dokaz serving putanje (Kafka → Spark → Elasticsearch → Kibana).
4. **G4 – Temelj za KT3 bez preprojektovanja**: window funkcije nad transformed tabelom, spajanje tok-paket nad Delta profilima.
5. **G5 – Radi na jednom laptopu**: nativne arm64 slike, profili, podela resursa.
6. **G6 – Svaka komponenta je objašnjiva na odbrani**: proizvodi obrađeni na predavanjima, verzije fiksirane.

## 6. Bolne tačke i šta ih rešava

Kao na tabli sa predavanja: rešene stavke su precrtane.

| Bolna tačka | Komponenta / odluka koja je rešava | Status |
|---|---|---|
| ~~Stari prototip se ne pokreće iz čistog klona (nedostaju `.env` i `hadoop.env`)~~ | `compose.yaml` u korenu, `.env.example` u git-u, `${VAR:?}` provere | KT2 |
| ~~`bde2020` slike su mrtve i samo amd64~~ | Zvanične slike (Spark, Kafka, ES, Airflow) + sopstvena Hadoop slika | KT2 |
| ~~Zvanična Hadoop slika je samo amd64 (emulacija)~~ | Sopstvena multi-arch Hadoop 3.5.0 slika (aarch64 tarball, provera SHA-512) | KT2 |
| ~~"Raw" zona prototipa nije bila sirova~~ | `01_ingest_raw`: bajt-kopija CSV-a + manifest; Binance arhiva kao append-only Delta | KT2 |
| ~~Ponovljeno učitavanje pravi duplikate~~ | Insert-only `MERGE` po `tx_hash` | KT2 |
| ~~Extractor završava sa kodom 0 i kada odustane → delimični podaci izgledaju kao uspeh~~ | Ispravka izlaznog koda u `ethcsv`; DAG dodatno proverava log | KT2 |
| ~~`-size-mb` seče opseg na starom kraju i ostavlja rupe~~ | DAG ograničava broj blokova (`max_blocks`), `-size-mb` praktično isključen | KT2 |
| ~~Reorganizacija lanca (reorg) bi mogla da promeni već učitane blokove~~ | DAG ide samo do **finalizovanog** bloka | KT2 |
| ~~Python u Airflow-u (3.12) ≠ Python u Spark slici (3.10)~~ | `docker exec spark-master spark-submit`: drajver radi u Spark slici | KT2 |
| ~~Prva Spark aplikacija uzme sva jezgra klastera~~ | `spark.deploy.defaultCores=2`, eksplicitna podela za tok i batch | KT2 |
| ~~Binance ključevi se razlikuju samo po veličini slova~~ | Pozicioni cast u strukturu sa novim imenima | KT2 |
| ~~bookTicker nema vreme događaja~~ | Producer dodaje `ingest_ts` | KT2 |
| ~~Mali fajlovi iz toka~~ | Trigger 1 min, `coalesce(1)`, sažimanje zatvorenih dana (`OPTIMIZE`) jednom na sat u pozadinskoj niti | KT2 |
| ~~Delta auto compaction je posle restarta prepisivao celu dnevnu particiju pri svakom commit-u~~ | Auto compaction uklonjen; `OPTIMIZE … WHERE <dan> < current_date()` samo nad zatvorenim danima | KT2 |
| ~~Pad Elasticsearch-a je obarao celu aplikaciju toka (i upis u lake)~~ | Samo serving upit čeka ES; upiti ka lake-u rade dalje; ES ima `restart: unless-stopped` | KT2 |
| ~~Svaki Airflow kontejner je generisao svoj Fernet ključ, pa scheduler nije mogao da dešifruje Variable~~ | Jedan zajednički `AIRFLOW_FERNET_KEY` u `.env` | KT2 |
| ~~Batch podrazumevane vrednosti su gazile `--conf spark.cores.max`~~ | `common.spark_session` prvo inicijalizuje JVM, pa `setIfMissing` poštuje `spark-submit` argumente | KT2 |
| Marko preplaćuje gas, ne zna napojnicu | Q1–Q5 nad transformed (window funkcije) → curated → ES → Kibana | KT3 |
| Marko kasno reaguje na pokrete cene, ne zna cenu tx u USD | S1–S3 (prozori; spajanje tok-paket sa profilom gasa) | KT3 |
| Jelena: koncentracija volumena, botovi, ugovori, builder-i | Q6–Q12 | KT3 |
| Jelena: manipulacija i likvidnosni stres | S4 (tok-tok), S5 (prozor + tok-paket) | KT3 |
| Jelena mora da ponovi i objasni svaki broj | Nepromenljiv raw, manifest sa SHA-256, Delta istorija i time travel | KT2 (temelj) |

## 7. Teme za kasnije (follow-ups)

- KT3: `04_curated.py` (Q1–Q12 i dva profila), S1–S5 u `stream_app`, Kibana dashboardi izvezeni u `ndjson`, DAG `streaming_monitor`.
- Index template za `stream-*` i `batch-*` (vremenska polja tipa `date`).
- Kalibracija pragova S2 i S4 na prvim danima podataka.
- Dopuna 20 izgubljenih blokova iz početnog skupa (extractor + `seed` režim).
- `VACUUM` za Delta tabele (fajlovi stariji od 30 dana) još nije zakazan; sažimanje toka po satu treba posmatrati u radu (prvo pravo pokretanje posle ponoći UTC); `OPTIMIZE` za transformed Ethereum posle većeg broja inkrementalnih učitavanja.
- Memorija: Docker Desktop podići na ≥ 12 GB (16 GB udobno) pre odbrane.
- Da li `trades_1m_es` u KT3 postaje deo S2/S3, da bi analitičkih obrada toka ostalo najviše pet.
- Za produkciju: HDFS HA, 3 Kafka brokera sa RF 3, Spark na Kubernetes-u umesto `docker.sock`, bezbednost ES-a i Kafke.

---

## 8. Atributi kvaliteta i ograničenja

| ID | Atribut | Scenario | Merilo | Kako ga arhitektura ispunjava |
|---|---|---|---|---|
| QA1 | Skalabilnost | Obim podataka poraste 10 puta | Dodaje se Spark worker i HDFS datanode, bez izmene koda | Particionisanje po danu, Spark standalone sa workerima kao kopijama servisa, Kafka particije |
| QA2 | Pouzdanost toka | Streaming aplikacija ne radi 10 minuta | Posle restarta nastavlja od checkpoint-a, ništa se ne gubi | Kafka retencija 72 h, offseti u checkpoint-u na HDFS-u, idempotentni Delta sink i ES upis sa determinističkim ID-jem. Provereno: restart `stream-app` i ponavljani padovi – raw offseti neprekidni, 0 duplikata; ES ugašen – lake upis nastavljen, propušteni prozori dopisani bez rupa |
| QA3 | Ponovljivost | Greška u transformaciji | Transformed se ponovo gradi iz raw-a | Nepromenljiv raw (bajt-kopija, append-only Delta), `02_transform --rebuild`, time travel 30 dana |
| QA4 | Latencija toka | Trgovina se izvrši na berzi | Rezultat u ES najkasnije trajanje prozora + watermark (30 s) + trigger | Event time, watermark 30 s, trigger 30 s za serving upit |
| QA5 | Prenosivost | Novi računar | `cp .env.example .env` i `docker compose up -d` podižu sistem | Fiksirane verzije, jar-ovi u slici, multi-arch slike |
| QA6 | Idempotentnost | DAG se pokrene dvaput za isti opseg | Nema duplikata ni u jednoj zoni | Raw preskače isti fajl, insert-only `MERGE`, vodeni žig nikad ne ide unazad. Provereno: ponovljen `transform` → `MERGE inserted 0 rows`, tabela ostaje na istoj verziji |

| ID | Ograničenje |
|---|---|
| C1 | Jedan laptop (arm64), ograničena memorija Docker VM-a (sada ~7,8 GB; za sve profile treba ≥ 12 GB) |
| C2 | Besplatni izvori i alati |
| C3 | Zahtevi predmeta: data lake sa tri zone, paralelna obrada, window funkcije, tok sa prozorima i spajanjem, orkestracija, sve u kontejnerima |
| C4 | Javni RPC čvor sa ograničenjem brzine; Binance prekida vezu na 24 h |

---

## 9. Promene u odnosu na KT1

Dijagram iz [`architecture.md`](architecture.md) zamenjuje slajdove 14 i 16 KT1 prezentacije.

| KT1 | Sada | Zašto |
|---|---|---|
| Primarni skup iz Google BigQuery (slajd 14) | Sopstveni Go extractor preko JSON-RPC-a | Receipts polja (`gas_used`, `status`, `effective_gas_price`), svež period i stvarno automatizovano učitavanje |
| CoinGecko kao tok (slajd 14) | Binance javni WebSocket | Pravi tok trgovina i order book-a, bez ključa |
| Citus + Metabase za paketne rezultate (slajd 16) | Elasticsearch + Kibana za paket i tok | Predavanje 05 navodi ES/Kibana kao serving sloj; Metabase ne čita ES, pa bi bila dva alata za prikaz; ~2 GB RAM-a i 3 kontejnera manje |
| Parquet u transformed i curated | Delta Lake (i raw arhiva toka kao append-only Delta) | ACID, `MERGE`, time travel, osvežavanje statičke strane spajanja tok-paket |
| Airflow 2.10 + SparkSubmitOperator (sopstvena specifikacija) | Airflow 3.4.1 + `docker exec` | Airflow 2 nema podršku od 2026-04-22; Python neusklađenost sa Spark slikom |
| Spark 3.5.3, ES 8.15, Kafka 3.9 (sopstvena specifikacija) | Spark 4.1.4, ES 9.6.0, Kafka 4.4.0 | Verzije sa predavanja (4.x, KRaft) i postojeći konektori |
| `docker-compose.yml`, `big-data-system/` | `compose.yaml` u korenu repozitorijuma | Konvencija sa predavanja 02; `git clone && docker compose up` radi iz korena |

Odluke su reverzibilne: Citus bi se mogao dodati kao još jedan sink iz curated zone bez izmene ostatka sistema.

---

## 10. Dnevnik odluka (ADR)

| # | Odluka | Razmatrane alternative | Zašto |
|---|---|---|---|
| D1 | **HDFS** kao skladište lake-a (1 namenode + 2 datanode-a, replikacija 2) | MinIO/S3, SeaweedFS | Obrađen na predavanjima (Hadoop 3.5.0); direktna podrška u Spark-u; atomični `rename` čini Delta log bezbednim bez dodatnog LogStore-a. MinIO community edition je arhiviran (od oktobra 2025 nema besplatnih slika). SeaweedFS je lagan, ali traži s3a podešavanja i ima malo materijala na predmetu |
| D2 | **Sopstvena multi-arch Hadoop 3.5.0 slika** (`eclipse-temurin:17-jre` + zvanični tarball, provera SHA-512, ne-root korisnik) | Zvanična `apache/hadoop` (samo amd64, emulacija), slike zajednice | HDFS dodiruje svaki posao i svaki checkpoint; emulacija je sporija i nestabilnija. Prelazak na zvaničnu sliku je izmena od dva reda |
| D3 | **Delta Lake 4.5** u transformed (i curated u KT3) | Čist Parquet, Iceberg, Hudi | Obrađen na predavanju 03 sa kodom; `MERGE` = idempotentno učitavanje; time travel = ponovljivost; tabela je putanja, ne treba katalog (Iceberg ga traži); Delta statička strana spajanja tok-paket se osvežava po mikro-batch-u, Parquet ne. Hudi ima najviše podešavanja |
| D4 | **Raw arhiva toka kao Delta sa `delta.appendOnly=true`** | JSON/Parquet fajlovi u raw zoni | Nepromenljivost sprovodi tabela, ne dogovor; transakcioni, idempotentni streaming sink; Delta tabela je i izvor toka za transformed (D16). Kolona `value` i dalje čuva originalni JSON, uz Kafka metapodatke (predavanje 05, s.157) |
| D5 | **Raw Ethereum = bajt-kopija CSV-a + manifest**, preko Hadoop FileSystem API-ja iz drajvera | Spark prepisuje CSV u Parquet već u raw-u (prototip); `hdfs dfs -put` iz Airflow-a | Raw mora biti "kakav je stigao"; atomični `rename` iz `_tmp_`; SHA-256 u manifestu za reviziju; Airflow slika ne mora da ima Hadoop klijent |
| D6 | **Spark 4.1.4** (Scala 2.13, Java 17) za paket i tok | Spark 3.5.10, Spark 4.2, Spark 4.3, Flink | 4.x kao na predavanjima; 4.1 je najnovija verzija za koju postoje i ES konektor i Delta. Za 4.2 ES konektor ne postoji; 4.3 je izbacila Python 3.10 koji zvanična slika koristi. Flink bi bio drugi klaster i drugi jezik (+2–3 GB), a njegov ES konektor je zastareo |
| D7 | **Kafka 4.4 (KRaft)**, jedan broker, 3 particije, RF 1, retencija 72 h; producer `acks=all` + idempotencija | WebSocket direktno u Spark, Redpanda, RabbitMQ | Tampon i ponovno čitanje posle pada (QA2); nativni Spark izvor; Kafka se na KT3 boduje posebno. Redpanda je pod BSL licencom; RabbitMQ briše poruke posle potvrde i nema zvanični Spark izvor |
| D8 | **Jedna streaming aplikacija** sa više upita (servis `stream-app`, client mode) | Posebna aplikacija po upitu; tok kao Airflow zadatak | Standalone dodeljuje jezgra po aplikaciji; više aplikacija bi zauzelo ceo laptop. Tok je neprekidan, Airflow je za konačne poslove |
| D9 | **Podela resursa u Spark-u**: `spark.deploy.defaultCores=2`; tok `cores.max=2`, 1 jezgro i 768 MB po executor-u (po jedan na svakom workeru; izmeren vrh ~400 MB), drajver 768 MB; batch 1 jezgro / 1 GB po executor-u, `cores.max=2` (4 za veliki backfill bez toka); **FAIR pulovi** `ingest` i `serving` u aplikaciji toka (`spark/jobs/stream/fairscheduler.xml`; `serving` ima `minShare=1`) | Podrazumevano (prva aplikacija uzme sva jezgra), FIFO raspoređivanje | Tok i batch mogu da rade istovremeno na 2 × 2 jezgra (provereno: `etherflow-stream` sa 2 jezgra i batch posao sa druga 2); ES upit ne čeka iza upisa u lake. Memorija VM-a je stroža granica od jezgara: na ~8 GB ne pokretati dodatne Spark poslove uz tok |
| D10 | **Elasticsearch 9.6 + Kibana** za serving | Citus + Metabase (KT1), Druid, ClickHouse, Grafana | Predavanje 05 (s.50, s.71) navodi ES/Kibana kao serving sloj; jedan par alata za paket i tok; manje RAM-a. Metabase ne čita ES; Druid traži 8 kontejnera i ≥ 6 GB i samo je amd64; ClickHouse preporučuje ≥ 8 GB. Grafana ima besplatna obaveštenja, ostaje opcija |
| D11 | **Airflow 3.4.1, LocalExecutor** | Airflow 2.10, CeleryExecutor, Dagster, Prefect, cron | DAG kao kod, ponovni pokušaji, raspored, UI. Airflow 2 nema podršku od 2026-04-22. LocalExecutor je dovoljan za jednu mašinu; cron nema zavisnosti, ponovne pokušaje ni pregled |
| D12 | **`docker exec spark-master spark-submit`** iz BashOperator-a (docker CLI + montiran `docker.sock`), sa `trap` koji gasi drajver | SparkSubmitOperator, SSHOperator, DockerOperator | Drajver radi u Spark slici (Python 3.10, isti kao na workerima); Airflow 3.4.1 traži Python ≥ 3.11, pa bi SparkSubmitOperator tražio sopstvene slike sa usklađenim verzijama. Cena: `docker.sock` je root pristup hostu (predavanje 02, s.77); prihvaćeno za laptop sa jednim korisnikom i portovima na localhost-u. `docker exec` ne prosleđuje signale, pa `trap` + `pkill` gasi drajver kad Airflow prekine zadatak; `spark-submit` se pokreće u pozadini uz `wait $!`, jer bash ne izvršava `trap` dok čeka komandu u prvom planu (provereno: izlaz 143, procesi drajvera 2 → 0) |
| D13 | **Opseg blokova do finalizovanog bloka, sa ograničenjem `max_blocks` po pokretanju**; vodeni žig = max(Variable `eth_last_block`, najveći `<end>` iz imena raw fajlova) | Do najnovijeg bloka; ograničenje veličinom (`-size-mb`); samo Variable | Finalizovani blokovi se ne menjaju (nema reorg-a) → raw ostaje istinit; extractor ide unazad od `-end`, pa bi `-size-mb` presekao stari kraj i ostavio rupu; raw zona je izvor istine za vodeni žig |
| D14 | **Strog izlazni kod extractora** (≠ 0 kad opseg nije završen zbog greške ili prekida) | Ostaviti exit 0 i proveravati samo log | Airflow zaključuje uspeh iz izlaznog koda; delimičan CSV bi pomerio vodeni žig preko nepreuzetih blokova. Provera loga (`GRESKA`) ostaje kao druga zaštita |
| D15 | **Insert-only `MERGE` sa listom dana kao literalom + CHECK ograničenja + zadržavanje 30 dana** | Prepisivanje cele tabele pri svakom učitavanju (prvobitna specifikacija), `replaceWhere` po danu | Cena učitavanja zavisi od novih dana, ne od cele istorije; ponovljeno učitavanje ubacuje 0 redova; invarijante važe za svakog pisca; time travel 30 dana |
| D16 | **Transformed tokovi čitaju raw Delta arhivu kao izvor toka** (bronze → silver); samo serving putanja (`trades_1m_es`, u KT3 S1–S5) čita Kafku direktno | Transformed čita Kafku paralelno sa arhivom | Predavanje 05 (s.163): ne pisati u silver direktno iz uvlačenja – oštećen zapis ili promena šeme utiču samo na korak raw → transformed, a transformed se uvek može ponovo izgraditi iz raw-a istim funkcijama. Cena je jedan trigger kašnjenja više, što je za lake prihvatljivo; brza putanja ostaje na Kafki (vidi [`data-lake.md`](data-lake.md), pogl. 4) |
| D17 | **Event time** iz Binance poruka, watermark 30 s; `ingest_ts` za bookTicker | Processing time | Tačni prozori i kad poruke kasne; bookTicker nema vreme događaja |
| D18 | **Sva vremena u UTC** | Lokalno vreme | Blockchain i Binance rade u UTC; nema grešaka oko "sata u danu" |
| D19 | **Profili u compose-u**: jezgro (bez profila), `stream`, `batch`, `tools` | Sve odjednom | Na laptopu sa ograničenom memorijom pokreće se samo deo koji se koristi |
| D20 | **Struktura po specifikaciji u korenu repozitorijuma** (`compose.yaml`, `hadoop/`, `spark/`, `airflow/`, `extractor/`, `producer/`, `docs/`) | Zadržati `big-data-system/` | `git clone && docker compose up` iz korena (konvencija predavanja 02); specifikacija i repozitorijum se poklapaju |
| D21 | **Sažimanje zatvorenih dana jednom na sat** (`OPTIMIZE … WHERE <particija> < current_date()` u pozadinskoj niti `stream-app`) | Delta auto compaction; bez sažimanja | Auto compaction drži brojače malih fajlova u memoriji drajvera, pa je posle restarta prepisivao celu dnevnu particiju pri svakom commit-u (kvadratni rast uz zadržavanje od 30 dana). `OPTIMIZE` nad zatvorenim danima ne dira tekući dan, ponovljen je no-op, a njegov commit ne nosi nove podatke pa ga Delta izvor toka preskače |
| D22 | **Serving putanja izolovana od lake-a**: ako ES ne radi, čeka samo `trades_1m_es`; indeks sa eksplicitnim mapiranjem i 0 replika; ES sa `restart: unless-stopped` | Ceo upit pada i aplikacija se restartuje | Prvobitno je pad ES-a obarao celu aplikaciju (~9 min ponavljanih restarta) i zaustavljao upis u lake. Lake je izvor istine i ne sme da zavisi od serving sloja; deterministički ID dokumenta omogućava dopisivanje propuštenih prozora bez duplikata |
