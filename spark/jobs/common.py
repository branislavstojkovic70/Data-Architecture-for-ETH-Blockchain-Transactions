"""Shared paths, schemas and the Spark session factory for EtherFlow jobs.

Shipped to the driver and executors with `spark-submit --py-files /opt/etherflow/jobs/common.py`.
"""
import logging
import os
import sys

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import (DecimalType, IntegerType, LongType, ShortType, StringType, StructField,
                               StructType)

# ---------------------------------------------------------------- data lake (fully qualified HDFS paths)
LAKE = os.getenv("LAKE", "hdfs://namenode:8020/lake")
CHECKPOINTS = os.getenv("CHECKPOINTS", "hdfs://namenode:8020/checkpoints")
LANDING = os.getenv("LANDING", "/data/landing")

RAW_ETH_TX = f"{LAKE}/raw/ethereum/transactions"
RAW_BINANCE_TRADES = f"{LAKE}/raw/binance/trades"
RAW_BINANCE_BOOK = f"{LAKE}/raw/binance/book"

TRANSFORMED_ETH_TX = f"{LAKE}/transformed/ethereum/transactions"
TRANSFORMED_BINANCE_TRADES = f"{LAKE}/transformed/binance/trades"
TRANSFORMED_BINANCE_BOOK = f"{LAKE}/transformed/binance/book"

CURATED = f"{LAKE}/curated"

# ---------------------------------------------------------------- raw Ethereum CSV (ethcsv, 24 columns)
_L, _S, _I, _H = LongType(), StringType(), IntegerType(), ShortType()
RAW_ETH_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("block_number", _L), ("block_hash", _S), ("block_timestamp", _L), ("block_time_utc", _S),
    ("miner", _S), ("base_fee_per_gas", _L), ("tx_hash", _S), ("tx_index", _I),
    ("from_address", _S), ("to_address", _S),
    ("value_wei", DecimalType(38, 0)),     # up to 23 digits, does not fit a long
    ("value_eth", DecimalType(38, 18)),
    ("gas_limit", _L), ("gas_price", _L), ("max_fee_per_gas", _L), ("max_priority_fee_per_gas", _L),
    ("nonce", _L), ("tx_type", _H), ("input_method_id", _S), ("input_size_bytes", _I),
    ("gas_used", _L), ("effective_gas_price", _L), ("status", _H), ("contract_address", _S),
]])
RAW_ETH_HEADER = ",".join(f.name for f in RAW_ETH_SCHEMA.fields)

# ---------------------------------------------------------------- batch resource defaults
# Two workers x 2 cores x 2 GB: one 1-core/1g executor per worker leaves room for the stream app.
# Set BATCH_CORES_MAX=4 (or --conf spark.cores.max=4) for a backfill while the stream profile is down.
BATCH_DEFAULTS = {
    "spark.cores.max": os.getenv("BATCH_CORES_MAX", "2"),
    "spark.executor.cores": "1",
    "spark.executor.memory": os.getenv("BATCH_EXECUTOR_MEMORY", "1g"),
    "spark.sql.shuffle.partitions": "32",
    "spark.sql.parquet.compression.codec": "zstd",
}


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    return logging.getLogger(name)


def spark_session(app: str, extra: dict | None = None) -> SparkSession:
    """Session with the batch defaults. Values passed to spark-submit (--conf/--master) win over
    BATCH_DEFAULTS; `extra` (job-specific settings) wins over both."""
    # Attach to the JVM first: only then does SparkConf() load spark-defaults.conf and the spark-submit
    # arguments (otherwise it is empty and the defaults below would override --conf).
    SparkContext._ensure_initialized()
    conf = SparkConf()
    for k, v in BATCH_DEFAULTS.items():
        conf.setIfMissing(k, v)
    for k, v in (extra or {}).items():
        conf.set(k, v)
    conf.setAppName(app)  # spark-submit already set it to the script name
    spark = SparkSession.builder.config(conf=conf).getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
