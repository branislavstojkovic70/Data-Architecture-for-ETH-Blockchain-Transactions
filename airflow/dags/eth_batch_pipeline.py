"""
eth_batch_pipeline - EtherFlow batch lane (Airflow 3.4, Task SDK).

compute_range -> extract_eth -> ingest_raw -> save_last_block -> transform -> quality_check
                                              save_last_block -> cleanup_landing

Modes (trigger form / dag_run.conf):
  incremental (default, also the schedule): blocks (watermark, watermark + max_blocks] capped at the
      finalized head. Watermark = max(Variable eth_last_block, highest <end> among raw files
      eth_<start>_<end>.csv). Empty lake and no Variable -> a manual run cold-starts with the newest
      max_blocks blocks; a scheduled run skips (seed first).
  seed: ingest an existing landing file eth_<start>_<end>.csv without calling the extractor.
Demo: trigger incremental with max_blocks=50 (about 5 MB, the whole DAG in a few minutes).

Spark jobs run inside the spark-master container via `docker exec ... spark-submit`, so the driver uses
the Spark image's Python/Java. ingest_raw needs no executors (local[1]); transform and quality_check use
the cluster with spark.cores.max = BATCH_CORES_MAX (default 2, leaves room for the stream app).
"""
from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.request
from datetime import timedelta, timezone

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, Variable, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

LANDING = "/data/landing"
RAW_DIR = "/lake/raw/ethereum/transactions"
WEBHDFS = os.getenv("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
SPARK = os.getenv("SPARK_MASTER_CONTAINER", "spark-master")
BATCH_CORES_MAX = int(os.getenv("BATCH_CORES_MAX", "2"))
JOBS = "/opt/etherflow/jobs"
WATERMARK = "eth_last_block"
FILE_RE = re.compile(r"^eth_(\d+)_(\d+)\.csv$")
NO_SIZE_CAP_MB = 1 << 20  # ethcsv stops at -size-mb from the NEWEST end; a hit would leave a hole


def rng(key: str) -> str:
    """Jinja snippet that pulls one field of compute_range's return value."""
    return "{{ ti.xcom_pull(task_ids='compute_range')['%s'] }}" % key


def _rpc_block_number(tag: str = "finalized") -> int:
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber",
                       "params": [tag, False]}).encode()
    req = urllib.request.Request(os.environ["ETH_RPC_URL"], data=body,
                                 headers={"Content-Type": "application/json",
                                          "User-Agent": "etherflow-airflow"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return int(json.load(resp)["result"]["number"], 16)


def _hdfs_ls(path: str) -> list[dict]:
    try:
        with urllib.request.urlopen(f"{WEBHDFS}{path}?op=LISTSTATUS", timeout=30) as resp:
            return json.load(resp)["FileStatuses"]["FileStatus"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        raise


def _raw_watermark() -> int:
    """Highest block already in the raw zone, parsed from file names (-1 if empty)."""
    best = -1
    for part in _hdfs_ls(RAW_DIR):
        if part["type"] == "DIRECTORY":
            for f in _hdfs_ls(f"{RAW_DIR}/{part['pathSuffix']}"):
                if m := FILE_RE.match(f["pathSuffix"]):
                    best = max(best, int(m[2]))
    return best


def spark_submit(task_id: str, job: str, args: str, timeout: timedelta, master: str | None = None) -> BashOperator:
    """spark-submit inside the Spark image via docker exec (the driver runs in spark-master)."""
    script = f"{JOBS}/batch/{job}"
    resources = f"--master '{master}'" if master else f"--conf spark.cores.max={BATCH_CORES_MAX}"
    return BashOperator(
        task_id=task_id,
        bash_command=f"""
set -euo pipefail
# docker exec does not forward signals: on timeout/kill stop the driver ourselves
trap 'docker exec {SPARK} pkill -f "{script}" || true; exit 143' TERM INT
docker exec {SPARK} /opt/spark/bin/spark-submit \\
  {resources} \\
  --py-files {JOBS}/common.py \\
  {script} {args} &
wait $!
""",
        execution_timeout=timeout,
        do_xcom_push=False,
    )


with DAG(
    dag_id="eth_batch_pipeline",
    description="Ethereum RPC -> landing -> HDFS raw -> transformed Delta (Spark) -> quality gate",
    schedule="0 2 * * *",                      # CronTriggerTimetable in Airflow 3
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                         # single writer for the watermark and the lake
    dagrun_timeout=timedelta(hours=8),
    default_args={
        "owner": "etherflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    params={
        "mode": Param("incremental", type="string", enum=["incremental", "seed"],
                      description="incremental = extract new blocks; seed = ingest an existing landing file"),
        "max_blocks": Param(7200, type="integer", minimum=1, maximum=50000,
                            description="Cap per run. 7200 ~ 1 day ~ 0.75 GB ~ 15 min. Demo: 50"),
        "seed_file": Param("", type="string",
                           description="mode=seed only: file in data/landing named eth_<start>_<end>.csv"),
        "workers": Param(4, type="integer", minimum=1, maximum=16, description="ethcsv -workers"),
        "batch": Param(10, type="integer", minimum=1, maximum=50, description="ethcsv -batch"),
        "keep_landing": Param(False, type="boolean",
                              description="Keep the landing CSV after it is safely in the raw zone"),
    },
    tags=["etherflow", "batch"],
    doc_md=__doc__,
) as dag:

    @task
    def compute_range() -> dict:
        ctx = get_current_context()
        p = ctx["params"]
        # run_after is always set; ds/ts exist only when the run has a logical_date
        ingest_date = ctx["dag_run"].run_after.astimezone(timezone.utc).strftime("%Y-%m-%d")

        if p["mode"] == "seed":
            name = p["seed_file"]
            m = FILE_RE.match(name or "")
            if not m:
                raise AirflowFailException("seed_file must be named eth_<start>_<end>.csv")
            if not os.path.isfile(f"{LANDING}/{name}"):
                raise AirflowFailException(f"{LANDING}/{name} not found")
            start, end = int(m[1]), int(m[2])
        else:
            last = max(int(Variable.get(WATERMARK, default="-1")), _raw_watermark())
            if last < 0 and ctx["dag_run"].run_type != "manual":
                # unpausing creates a scheduled run at once; never bootstrap from it (seed first)
                raise AirflowSkipException("Lake is empty: run mode=seed or trigger manually")
            head = _rpc_block_number("finalized")  # ~65 blocks behind latest, no reorgs
            start = last + 1 if last >= 0 else max(0, head - p["max_blocks"] + 1)
            end = min(start + p["max_blocks"] - 1, head)
            if start > end:
                raise AirflowSkipException(f"No new finalized blocks after {last}")
            print(f"watermark={last} finalized_head={head} lag_after_run={head - end}")

        return {"mode": p["mode"], "start": start, "end": end,
                "file": f"eth_{start}_{end}.csv", "ingest_date": ingest_date}

    r = compute_range()

    extract_eth = BashOperator(
        task_id="extract_eth",
        bash_command=f"""
set -euo pipefail
OUT="{LANDING}/{rng('file')}"
if [[ "{rng('mode')}" == "seed" ]]; then
  test -s "$OUT"
  echo "seed mode: using existing $OUT"
  exit 0
fi
LOG="$(mktemp)"; trap 'rm -f "$LOG"' EXIT
# ethcsv exits non-zero when the range is not complete (RPC gave up, null block, signal)
ethcsv -rpc "$ETH_RPC_URL" -start {rng('start')} -end {rng('end')} \\
  -size-mb {NO_SIZE_CAP_MB} -workers {{{{ params.workers }}}} -batch {{{{ params.batch }}}} \\
  -out "$OUT.part" 2>&1 | tee "$LOG"
# second guard: any GRESKA line means the file is incomplete
if grep -q 'GRESKA' "$LOG"; then echo "extractor reported an error, see log above" >&2; exit 1; fi
mv -f "$OUT.part" "$OUT"
""",
        execution_timeout=timedelta(hours=3),
        do_xcom_push=False,
    )

    ingest_raw = spark_submit(
        "ingest_raw", "01_ingest_raw.py",
        f"--file {LANDING}/{rng('file')} --ingest-date {rng('ingest_date')} "
        f"--start {rng('start')} --end {rng('end')}",
        timeout=timedelta(minutes=45),
        master="local[1]",                     # driver-only byte copy, no executors needed
    )

    @task
    def save_last_block(rng_: dict) -> int:
        current = int(Variable.get(WATERMARK, default="-1"))
        new = max(current, int(rng_["end"]))   # never moves backwards
        Variable.set(WATERMARK, str(new), description="Highest Ethereum block in the raw zone")
        return new

    saved = save_last_block(r)

    transform = spark_submit(
        "transform", "02_transform.py",
        f"--ingest-date {rng('ingest_date')}",
        timeout=timedelta(hours=1),
    )

    quality_check = spark_submit("quality_check", "03_quality.py", "", timeout=timedelta(minutes=30))
    # KT3: curated = spark_submit("curated", "04_curated.py", "", timeout=timedelta(hours=1))

    cleanup_landing = BashOperator(
        task_id="cleanup_landing",
        bash_command=f"""
set -euo pipefail
F="{LANDING}/{rng('file')}"
if [[ "{{{{ params.keep_landing | lower }}}}" == "true" ]]; then echo "keeping $F"; exit 0; fi
rm -f -- "$F" "$F.part"
echo "removed $F (copy is in the raw zone)"
""",
        retries=0,
        do_xcom_push=False,
    )

    r >> extract_eth >> ingest_raw >> saved >> transform >> quality_check
    saved >> cleanup_landing
