"""01_ingest_raw - copy one extractor CSV from the landing dir into the raw zone, byte for byte.

  raw/ethereum/transactions/ingest_date=<d>/<name>                 the unchanged CSV
  raw/ethereum/transactions/ingest_date=<d>/_manifest_<name>.json  bytes, sha256, block range, time

Raw is immutable: a file that is already there with the same size is skipped (safe retry), a different
size is an error. Only the driver works (Hadoop FileSystem API), so it is submitted with --master local[1].
"""
import argparse
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

from common import RAW_ETH_HEADER, RAW_ETH_TX, get_logger, spark_session

FILE_RE = re.compile(r"^eth_(\d+)_(\d+)\.csv$")
log = get_logger("01_ingest_raw")


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", required=True, help="local CSV, e.g. /data/landing/eth_<start>_<end>.csv")
    ap.add_argument("--ingest-date", default=datetime.now(timezone.utc).date().isoformat())
    ap.add_argument("--start", type=int, required=True, help="first block in the file")
    ap.add_argument("--end", type=int, required=True, help="last block in the file")
    a = ap.parse_args()

    name, size = os.path.basename(a.file), os.path.getsize(a.file)
    m = FILE_RE.match(name)
    if m and (int(m[1]), int(m[2])) != (a.start, a.end):
        sys.exit(f"{name} does not match --start {a.start} --end {a.end}")
    with open(a.file, newline="") as f:
        header = f.readline().rstrip("\r\n")
    if header != RAW_ETH_HEADER:
        sys.exit(f"unexpected header in {a.file}:\n  got      {header}\n  expected {RAW_ETH_HEADER}")

    spark = spark_session("ETH-01-IngestRaw")
    jvm = spark._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    part = Path(f"{RAW_ETH_TX}/ingest_date={a.ingest_date}")
    dst, tmp = Path(part, name), Path(part, f"_tmp_{name}")
    manifest = Path(part, f"_manifest_{name}.json")
    fs = dst.getFileSystem(spark._jsc.hadoopConfiguration())

    if fs.exists(dst):
        existing = fs.getFileStatus(dst).getLen()
        if existing != size:
            sys.exit(f"{dst.toString()} already exists with {existing} bytes (landing has {size}); raw is immutable")
        log.info("already ingested, skipping copy: %s", dst.toString())
    else:
        t0 = time.time()
        fs.mkdirs(part)
        fs.delete(tmp, False)  # leftover of an interrupted attempt
        fs.copyFromLocalFile(False, True, Path(f"file://{os.path.abspath(a.file)}"), tmp)
        copied = fs.getFileStatus(tmp).getLen()
        if copied != size:
            sys.exit(f"copy is {copied} bytes, expected {size}")
        if not fs.rename(tmp, dst):  # atomic on HDFS: readers never see a partial file
            sys.exit(f"rename {tmp.toString()} -> {dst.toString()} failed")
        secs = time.time() - t0
        log.info("copied %s (%d bytes) in %.1f s (%.0f MB/s)", dst.toString(), size, secs, size / 2**20 / max(secs, 1e-3))

    if not fs.exists(manifest):
        doc = {"file": name, "bytes": size, "sha256": sha256(a.file), "start": a.start, "end": a.end,
               "ingest_date": a.ingest_date, "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        out = fs.create(manifest, True)
        out.write(bytearray(json.dumps(doc, indent=2).encode()))
        out.close()
        log.info("manifest %s: %s", manifest.toString(), doc)

    st = fs.getFileStatus(dst)
    log.info("raw file %s: %d bytes, replication %d", dst.toString(), st.getLen(), st.getReplication())
    spark.stop()


if __name__ == "__main__":
    main()
