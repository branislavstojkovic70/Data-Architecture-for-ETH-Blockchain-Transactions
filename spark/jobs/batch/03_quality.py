"""03_quality - quality gate on the transformed Ethereum table.

Errors (exit 1, the DAG stops): duplicate tx_hash, status outside {0, 1}, gas_used > gas_limit,
missing tx_hash / block_number / from_address.
Warnings only: type>=2 transactions priced below the base fee, block numbers without transactions
(empty blocks are legal, so a gap is reported, not rejected).
"""
import sys

import pyspark.sql.functions as F
from pyspark.sql import Window

from common import TRANSFORMED_ETH_TX, get_logger, spark_session

log = get_logger("03_quality")


def main() -> int:
    spark = spark_session("ETH-03-Quality")
    tx = spark.read.format("delta").load(TRANSFORMED_ETH_TX)
    flag = lambda cond: F.sum(F.when(cond, 1).otherwise(0))  # noqa: E731
    m = tx.agg(
        F.count("*").alias("rows"),
        F.count_distinct("tx_hash").alias("distinct_tx_hash"),
        flag(~F.col("status").isin(0, 1) | F.col("status").isNull()).alias("bad_status"),
        flag(F.col("gas_used") > F.col("gas_limit")).alias("gas_used_over_limit"),
        flag(F.col("tx_hash").isNull() | F.col("block_number").isNull() | F.col("from_address").isNull())
        .alias("missing_required"),
        flag((F.col("tx_type") >= 2) & (F.col("effective_gas_price_gwei") < F.col("base_fee_gwei")))
        .alias("below_base_fee"),
        F.min("block_number").alias("min_block"),
        F.max("block_number").alias("max_block"),
        F.count_distinct("block_number").alias("distinct_blocks"),
        F.min("ts").alias("min_ts"),
        F.max("ts").alias("max_ts"),
        F.count_distinct("day").alias("days"),
    ).first().asDict()
    m["blocks_without_tx"] = (m["max_block"] - m["min_block"] + 1 - m["distinct_blocks"]) if m["rows"] else 0
    for k, v in m.items():
        log.info("%-20s %s", k, v)

    if m["rows"] == 0:
        log.error("FAILED: transformed table is empty")
        return 1
    if m["below_base_fee"]:
        log.warning("%d type>=2 transactions priced below the base fee", m["below_base_fee"])
    if m["blocks_without_tx"]:
        log.warning("%d block numbers in [%d, %d] have no transactions (empty blocks or a gap in raw)",
                    m["blocks_without_tx"], m["min_block"], m["max_block"])
        # A global window runs in one partition; fine for ~7k block numbers per day (silence Spark's warning)
        spark.sparkContext.setLogLevel("ERROR")
        prev = F.lag("block_number").over(Window.orderBy("block_number"))
        gaps = (tx.select("block_number").distinct().withColumn("prev", prev)
                .where(F.col("block_number") - F.col("prev") > 1)
                .select((F.col("prev") + 1).alias("first"), (F.col("block_number") - 1).alias("last"))
                .orderBy("first").limit(20).collect())
        spark.sparkContext.setLogLevel("WARN")
        log.warning("missing block ranges (first 20): %s",
                    ", ".join(f"{g['first']}" if g["first"] == g["last"] else f"{g['first']}-{g['last']}" for g in gaps))

    errors = {
        "duplicate tx_hash": m["rows"] - m["distinct_tx_hash"],
        "status not in (0, 1)": m["bad_status"],
        "gas_used > gas_limit": m["gas_used_over_limit"],
        "missing required field": m["missing_required"],
    }
    failed = {k: v for k, v in errors.items() if v}
    spark.stop()
    if failed:
        log.error("FAILED: %s", failed)
        return 1
    log.info("PASSED: %d rows, %d blocks, %d days", m["rows"], m["distinct_blocks"], m["days"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
