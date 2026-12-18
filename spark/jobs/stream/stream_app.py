"""stream_app - EtherFlow streaming application: one Spark application, five Structured Streaming queries.

  Kafka ──────────► raw_trades, raw_book                 raw zone: original JSON + Kafka metadata (Delta, append-only)
  raw Delta ──────► transformed_trades, transformed_book  transformed zone: parsed and typed columns (Delta)
  Kafka (latest) ─► trades_1m_es                         speed path: 1-minute candles -> Elasticsearch `stream-trades-1m`

The transformed queries read the raw Delta archive, not Kafka (lecture 05: never write from ingestion directly to
silver): a malformed message or a schema change can only affect the raw -> transformed step, and the transformed tables
can always be rebuilt from raw with the same parse_* functions. A background thread compacts closed daily
partitions of the four lake tables once an hour.

Started by the `stream-app` compose service (profile `stream`) with `--py-files /opt/etherflow/jobs/common.py`.
"""
import json
import os
import pathlib
import threading
import time
import urllib.error
import urllib.request

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pyspark import SparkConf, SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQueryListener

from common import (CHECKPOINTS, RAW_BINANCE_BOOK, RAW_BINANCE_TRADES, TRANSFORMED_BINANCE_BOOK,
                    TRANSFORMED_BINANCE_TRADES, get_logger)

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
TOPIC_TRADES = "binance.ethusdt.trades"
TOPIC_BOOK = "binance.ethusdt.book"
ES_INDEX_TRADES_1M = "stream-trades-1m"
HEARTBEAT = pathlib.Path("/tmp/heartbeat")   # read by the compose healthcheck
COMPACT_EVERY_S = 3600

# Two workers x 2 cores / 2 GB: one 1-core executor per worker, so two cores (and a 1g batch executor per worker)
# stay free for batch jobs. 768m: measured peak heap ~400 MB per executor at ~25 msg/s.
# Values passed to spark-submit (--conf) win over these.
STREAM_DEFAULTS = {
    "spark.cores.max": "2",
    "spark.executor.cores": "1",
    "spark.executor.memory": "768m",
    "spark.scheduler.mode": "FAIR",          # pools `ingest` (lake) and `serving` (ES) share the executors
    # pool definitions next to this file; as a file: URI, a bare path would be resolved on HDFS (fs.defaultFS)
    "spark.scheduler.allocation.file": pathlib.Path(__file__).with_name("fairscheduler.xml").as_uri(),
    "spark.sql.shuffle.partitions": "4",     # only the 1-minute aggregation shuffles, and its state is tiny
}
TABLE_PROPERTIES = {
    "delta.deletedFileRetentionDuration": "interval 30 days",     # 30 days of time travel, VACUUM keeps them
}

# Binance JSON keys differ only by case (t/T, m/M, b/B, a/A) and Spark column names are case-insensitive,
# so a message is parsed into a struct and then cast *by position* into a struct with unique names.
TRADE_JSON = "struct<t:long,p:string,q:string,T:long,m:boolean,ingest_ts:long>"
TRADE_RENAMED = "struct<trade_id:long,p:string,q:string,trade_ms:long,is_sell:boolean,ingest_ms:long>"
BOOK_JSON = "struct<u:long,b:string,B:string,a:string,A:string,ingest_ts:long>"
BOOK_RENAMED = "struct<update_id:long,bid_s:string,bid_qty_s:string,ask_s:string,ask_qty_s:string,ingest_ms:long>"

TRADES_1M_MAPPING = {"properties": {
    "window_start": {"type": "date"},
    "window_end": {"type": "date"},
    **{f: {"type": "double"} for f in ("open", "high", "low", "close", "vwap", "volume_eth", "sell_volume_eth")},
    "trades": {"type": "long"},
}}

log = get_logger("stream_app")


# ---------------------------------------------------------------- transformations (stream or batch)
def to_raw(kafka_df: DataFrame) -> DataFrame:
    """Kafka record -> raw archive row: the message text exactly as received, plus where it came from."""
    return kafka_df.select(
        F.col("value").cast("string").alias("value"),
        F.col("key").cast("string").alias("key"),
        "topic",
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),        # (topic, kafka_partition, kafka_offset) identifies a message
        F.col("timestamp").alias("kafka_ts"),
        F.to_date("timestamp").alias("date"),
    )


def parse_trades(raw: DataFrame) -> DataFrame:
    """Raw trade messages -> typed trades. Works on a stream and on a batch read of the raw archive."""
    msg = F.from_json("value", TRADE_JSON).cast(TRADE_RENAMED)
    return (raw.select(msg.alias("m"), "kafka_ts")
            .select(
                "m.trade_id",
                F.col("m.p").try_cast("double").alias("price"),    # ANSI is on: a bad number becomes null, not an error
                F.col("m.q").try_cast("double").alias("qty"),
                "m.is_sell",                                       # buyer is maker -> the seller hit the bid
                F.timestamp_millis("m.trade_ms").alias("event_time"),
                F.timestamp_millis("m.ingest_ms").alias("ingest_time"),
                "kafka_ts")
            .where("trade_id IS NOT NULL AND price IS NOT NULL AND qty IS NOT NULL")   # bad rows stay in raw only
            .withColumn("quote_qty", F.col("price") * F.col("qty"))
            .withColumn("day", F.to_date("event_time")))


def parse_book(raw: DataFrame) -> DataFrame:
    """Raw bookTicker messages -> best bid/ask with mid price and spread."""
    msg = F.from_json("value", BOOK_JSON).cast(BOOK_RENAMED)
    return (raw.select(msg.alias("m"), "kafka_ts")
            .select(
                "m.update_id",
                F.col("m.bid_s").try_cast("double").alias("bid"),
                F.col("m.bid_qty_s").try_cast("double").alias("bid_qty"),
                F.col("m.ask_s").try_cast("double").alias("ask"),
                F.col("m.ask_qty_s").try_cast("double").alias("ask_qty"),
                F.timestamp_millis("m.ingest_ms").alias("book_time"),   # bookTicker has no event time of its own
                "kafka_ts")
            .where("bid IS NOT NULL AND ask IS NOT NULL")
            .withColumn("mid", (F.col("bid") + F.col("ask")) / 2)
            .withColumn("spread", F.col("ask") - F.col("bid"))
            .withColumn("spread_bps", F.try_divide(F.col("spread") * 1e4, F.col("mid")))
            .withColumn("day", F.to_date("book_time")))


def one_minute_candles(trades: DataFrame) -> DataFrame:
    """Tumbling 1-minute windows: OHLC, VWAP, volume and sell-side volume. A window is emitted once,
    when the watermark (latest event time - 30 s) passes its end."""
    return (trades.withWatermark("event_time", "30 seconds")
            .groupBy(F.window("event_time", "1 minute"))
            .agg(F.min_by("price", "event_time").alias("open"),
                 F.max("price").alias("high"),
                 F.min("price").alias("low"),
                 F.max_by("price", "event_time").alias("close"),
                 F.try_divide(F.sum("quote_qty"), F.sum("qty")).alias("vwap"),
                 F.sum("qty").alias("volume_eth"),
                 F.sum(F.when(F.col("is_sell"), F.col("qty")).otherwise(0.0)).alias("sell_volume_eth"),
                 F.count("*").alias("trades"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "open", "high", "low", "close", "vwap", "volume_eth", "sell_volume_eth", "trades"))


# ---------------------------------------------------------------- sources and sinks
def read_kafka(spark: SparkSession, topic: str, starting_offsets: str) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)   # first start only; afterwards the checkpoint decides
            .option("failOnDataLoss", "false")             # down longer than Kafka retention (72 h): continue
            .option("maxOffsetsPerTrigger", 200000)        # bounded micro-batches when catching up
            .load())


def create_table(spark: SparkSession, path: str, schema, partition_col: str, append_only: bool = False) -> None:
    """Create the Delta table with its properties before the first write (a streaming sink cannot set them).
    `path` must be the same string the query writes to, or Delta sees two different locations."""
    builder = DeltaTable.createIfNotExists(spark).location(path).addColumns(schema).partitionedBy(partition_col)
    properties = dict(TABLE_PROPERTIES, **({"delta.appendOnly": "true"} if append_only else {}))
    for key, value in properties.items():
        builder = builder.property(key, value)
    builder.execute()


def start_delta_query(spark: SparkSession, name: str, df: DataFrame, path: str, partition_col: str):
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest")
    query = (df.coalesce(1)                                # one file per partition per trigger
             .writeStream.queryName(name).format("delta").outputMode("append")
             .partitionBy(partition_col)
             .option("checkpointLocation", f"{CHECKPOINTS}/stream/{name}_v1")
             .trigger(processingTime="1 minute")
             .start(path))
    log.info("started %-18s -> %s (trigger 1 min, pool ingest)", name, path)
    return query


def ensure_es_index(index: str, mappings: dict) -> None:
    """Wait until Elasticsearch answers, then create the index with an explicit mapping if it is missing
    (dynamic mapping would store prices as `float` and the window times, written as epoch ms, as `long`).
    Only the serving query waits here; the lake queries keep running while Elasticsearch is down."""
    url, waiting = f"{ES_URL}/{index}", False
    while True:
        try:
            urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=10)
            return
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
            break
        except OSError as e:   # connection refused, no route to host, timeout
            if not waiting:
                log.warning("Elasticsearch unreachable (%s); %s waits, the lake queries continue", e, index)
                waiting = True
            time.sleep(15)
    body = json.dumps({"settings": {"number_of_replicas": 0},   # single node: a replica could never be assigned
                       "mappings": mappings}).encode()
    urllib.request.urlopen(urllib.request.Request(url, data=body, method="PUT",
                                                  headers={"Content-Type": "application/json"}), timeout=10)
    log.info("created Elasticsearch index %s", index)


def write_candles_to_es(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink. The document id is the window start in ms, so a micro-batch replayed after a
    restart overwrites the same documents instead of adding duplicates (idempotent upsert)."""
    ensure_es_index(ES_INDEX_TRADES_1M, TRADES_1M_MAPPING)
    (batch_df.withColumn("doc_id", F.unix_millis("window_start").cast("string"))
     .write.format("org.elasticsearch.spark.sql")
     .option("es.mapping.id", "doc_id")
     .option("es.mapping.exclude", "doc_id")
     .mode("append")
     .save(ES_INDEX_TRADES_1M))


def compact_closed_partitions(spark: SparkSession, tables: list) -> None:
    """Small-file maintenance, hourly in a background thread. Every trigger adds one small file per partition
    (~1440 a day); once a day is over (UTC) OPTIMIZE bin-packs it into a few large files, and an already compacted
    day is a no-op. OPTIMIZE commits have dataChange=false: readers and the Delta streaming source ignore them.
    Delta auto compaction is not used: it keeps its small-file counts in driver memory, and after an app restart
    it rewrote the whole current-day partition on every trigger."""
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest")
    while True:
        for path, partition_col in tables:
            try:
                m = spark.sql(f"OPTIMIZE delta.`{path}` WHERE {partition_col} < current_date()").first().metrics
                if m.numFilesRemoved:
                    log.info("compacted %s: %d files -> %d", path, m.numFilesRemoved, m.numFilesAdded)
            except Exception as e:   # maintenance must never stop the ingestion
                log.warning("compaction of %s failed: %s", path, e)
        time.sleep(COMPACT_EVERY_S)


class Heartbeat(StreamingQueryListener):
    """Touches HEARTBEAT on every query event; the container turns unhealthy when it goes stale."""

    def onQueryStarted(self, event):
        HEARTBEAT.touch()

    def onQueryProgress(self, event):
        HEARTBEAT.touch()

    def onQueryIdle(self, event):
        HEARTBEAT.touch()

    def onQueryTerminated(self, event):
        if event.exception:
            log.error("query %s failed: %s", event.id, event.exception)


def stream_session() -> SparkSession:
    """Like common.spark_session, but with the streaming resource profile instead of the batch one."""
    SparkContext._ensure_initialized()   # loads spark-defaults.conf and --conf first, so setIfMissing respects them
    conf = SparkConf()
    for key, value in STREAM_DEFAULTS.items():
        conf.setIfMissing(key, value)
    spark = SparkSession.builder.config(conf=conf.setAppName("etherflow-stream")).getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


# ---------------------------------------------------------------- application
def main() -> None:
    spark = stream_session()
    spark.streams.addListener(Heartbeat())
    lake_tables = []

    # 1) raw zone: Kafka -> append-only Delta archive (replays the whole topic on the first start)
    for name, topic, path in [("raw_trades", TOPIC_TRADES, RAW_BINANCE_TRADES),
                              ("raw_book", TOPIC_BOOK, RAW_BINANCE_BOOK)]:
        raw = to_raw(read_kafka(spark, topic, "earliest"))
        create_table(spark, path, raw.schema, "date", append_only=True)
        start_delta_query(spark, name, raw, path, "date")
        lake_tables.append((path, "date"))

    # 2) transformed zone: raw Delta archive -> parsed Delta tables (the Delta source reads only new commits;
    #    OPTIMIZE commits on raw carry no new data and are skipped, so no skipChangeCommits is needed)
    for name, parse, source, path in [
            ("transformed_trades", parse_trades, RAW_BINANCE_TRADES, TRANSFORMED_BINANCE_TRADES),
            ("transformed_book", parse_book, RAW_BINANCE_BOOK, TRANSFORMED_BINANCE_BOOK)]:
        parsed = parse(spark.readStream.format("delta").load(source))
        create_table(spark, path, parsed.schema, "day")
        start_delta_query(spark, name, parsed, path, "day")
        lake_tables.append((path, "day"))

    threading.Thread(target=compact_closed_partitions, args=(spark, lake_tables), name="compactor", daemon=True).start()

    # 3) speed path: Kafka (only new messages) -> 1-minute candles -> Elasticsearch
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "serving")
    (one_minute_candles(parse_trades(to_raw(read_kafka(spark, TOPIC_TRADES, "latest"))))
     .writeStream.queryName("trades_1m_es").outputMode("append")
     .foreachBatch(write_candles_to_es)
     .option("checkpointLocation", f"{CHECKPOINTS}/stream/trades_1m_es_v1")
     .trigger(processingTime="30 seconds")
     .start())
    log.info("started %-18s -> Elasticsearch %s (trigger 30 s, pool serving)", "trades_1m_es", ES_INDEX_TRADES_1M)

    spark.streams.awaitAnyTermination()   # a failed query ends the app; compose restarts it from the checkpoints


if __name__ == "__main__":
    main()
