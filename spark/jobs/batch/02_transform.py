"""02_transform - raw Ethereum CSV -> transformed Delta table (typed, deduplicated, enriched).

  --ingest-date D   (repeatable) process the raw partition(s) ingest_date=D; insert-only MERGE on tx_hash,
                    so re-running the same date inserts nothing (idempotent)
  --rebuild         recompute the whole table from the entire raw zone (overwrite)

Output: transformed/ethereum/transactions, Delta, partitioned by `day` (block date, UTC).
"""
import argparse
import sys

import pyspark.sql.functions as F
from delta.tables import DeltaTable

from common import RAW_ETH_SCHEMA, RAW_ETH_TX, TRANSFORMED_ETH_TX, get_logger, spark_session

TX = TRANSFORMED_ETH_TX
CONSTRAINTS = {
    "required_fields": "tx_hash IS NOT NULL AND block_number IS NOT NULL AND from_address IS NOT NULL",
    "gas_used_le_limit": "gas_used <= gas_limit",
}
log = get_logger("02_transform")


def read_raw(spark, ingest_dates):
    reader = (spark.read.schema(RAW_ETH_SCHEMA)
              .option("header", True)
              .option("enforceSchema", False)   # header must match the schema names
              .option("mode", "FAILFAST")       # a malformed row fails the job instead of becoming nulls
              .option("basePath", RAW_ETH_TX))  # keep ingest_date as a column
    paths = [f"{RAW_ETH_TX}/ingest_date={d}" for d in ingest_dates] if ingest_dates else [RAW_ETH_TX]
    return reader.csv(paths)


def enrich(raw):
    gwei = lambda c: F.col(c).cast("double") / 1e9  # noqa: E731
    ts = F.timestamp_seconds("block_timestamp")
    method = F.lower("input_method_id")
    value_eth = F.col("value_eth")
    return raw.dropDuplicates(["tx_hash"]).select(
        F.lower("tx_hash").alias("tx_hash"),
        "block_number", "tx_index", "nonce",
        F.col("tx_type").cast("int").alias("tx_type"),
        "status",
        ts.alias("ts"),
        F.to_date(ts).alias("day"),
        F.date_trunc("hour", ts).alias("hour_ts"),
        F.hour(ts).alias("hour_of_day"),
        F.lower("miner").alias("builder"),
        *[F.lower(c).alias(c) for c in ("from_address", "to_address", "contract_address")],
        "value_wei",
        value_eth.cast("double").alias("value_eth"),
        "gas_limit", "gas_used",
        gwei("base_fee_per_gas").alias("base_fee_gwei"),
        gwei("gas_price").alias("gas_price_gwei"),
        gwei("effective_gas_price").alias("effective_gas_price_gwei"),
        gwei("max_fee_per_gas").alias("max_fee_gwei"),
        gwei("max_priority_fee_per_gas").alias("max_priority_fee_gwei"),
        # difference in wei first (exact), then to gwei
        ((F.col("effective_gas_price") - F.col("base_fee_per_gas")).cast("double") / 1e9).alias("priority_fee_gwei"),
        # gas_used * price can exceed a long, so multiply as doubles
        (F.col("gas_used").cast("double") * F.col("effective_gas_price").cast("double") / 1e18).alias("fee_eth"),
        F.try_divide(F.col("gas_used").cast("double"), F.col("gas_limit").cast("double")).alias("gas_usage_ratio"),
        method.alias("method_id"),
        "input_size_bytes",
        (F.col("status") == 0).alias("is_failed"),
        F.when(F.col("to_address").isNull(), "contract_creation")
         .when(F.col("input_size_bytes") == 0, "eth_transfer")
         .when(method == "0xa9059cbb", "erc20_transfer")
         .otherwise("contract_call").alias("tx_category"),
        F.when(F.col("value_wei") == 0, "0")
         .when(value_eth < 0.1, "<0.1")
         .when(value_eth < 1, "0.1-1")
         .when(value_eth < 10, "1-10")
         .when(value_eth < 100, "10-100")
         .otherwise("100+").alias("value_class"),
        "ingest_date",
    )


def log_last_commit(spark) -> None:
    last = DeltaTable.forPath(spark, TX).history(1).select("version", "operation", "operationMetrics").first()
    log.info("commit v%d %s: %s", last.version, last.operation, dict(sorted(last.operationMetrics.items())))


def add_constraints(spark) -> None:
    existing = DeltaTable.forPath(spark, TX).detail().first()["properties"]
    for name, expr in CONSTRAINTS.items():
        if f"delta.constraints.{name}" not in existing:
            spark.sql(f"ALTER TABLE delta.`{TX}` ADD CONSTRAINT {name} CHECK ({expr})")
            log.info("added constraint %s: %s", name, expr)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--ingest-date", action="append", help="YYYY-MM-DD, repeatable")
    g.add_argument("--rebuild", action="store_true")
    a = ap.parse_args()

    # columnPruning off: FAILFAST then validates every column, not only the ones a plan happens to read
    spark = spark_session("ETH-02-Transform", {"spark.sql.csv.parser.columnPruning.enabled": "false"})
    tx = enrich(read_raw(spark, None if a.rebuild else a.ingest_date))

    if a.rebuild or not DeltaTable.isDeltaTable(spark, TX):
        log.info("creating %s from %s", TX, "the whole raw zone" if a.rebuild else f"ingest_date in {a.ingest_date}")
        (tx.repartition("day")                     # one writer task per day -> few, large files
           .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
           .option("delta.deletedFileRetentionDuration", "interval 30 days")
           .partitionBy("day").save(TX))
        log_last_commit(spark)
        add_constraints(spark)
    else:
        days = sorted(r.day for r in tx.select("day").distinct().collect())
        if not days:
            log.warning("no rows for ingest_date in %s, nothing to merge", a.ingest_date)
            spark.stop()
            return
        day_list = ", ".join(f"DATE'{d}'" for d in days)
        log.info("merging ingest_date in %s into %s (days %s)", a.ingest_date, TX, day_list)
        table = DeltaTable.forPath(spark, TX)
        before = table.history(1).first().version
        # Insert-only MERGE: rows already in the table are skipped. The literal day list lets Delta prune the
        # target to the touched partitions (a dynamic condition alone would scan the whole table).
        (table.alias("t")
           .merge(tx.alias("s"), f"t.day IN ({day_list}) AND t.day = s.day AND t.tx_hash = s.tx_hash")
           .whenNotMatchedInsertAll()
           .execute())
        if table.history(1).first().version == before:
            # Delta writes no commit when an insert-only MERGE has nothing to insert
            log.info("MERGE inserted 0 rows: every source row is already in the table (still at v%d)", before)
        else:
            log_last_commit(spark)

    log.info("table rows: %d", spark.read.format("delta").load(TX).count())
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
