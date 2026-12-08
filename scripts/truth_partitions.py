"""Register the truth tables' dt partitions in Glue from what is in S3 (ADR 0025).

    python scripts/truth_partitions.py --account ACCT [--day YYYY-MM-DD]

Without --day, registers every dt= folder of every truth table (after a backfill, or once for an
existing history); with --day, only that day's folders. Called by scripts/sim_run.sh after it
syncs truth, under the same credentials (lhs-simulator-writer).

Why from S3 and not the local truth tree: the catalog should mirror the bucket, whoever wrote
it. Registering a partition that already exists counts as success, so reruns are safe. A folder
removed by a rerun leaves an empty registered partition, which Athena reads as no rows.

Standard library only (it runs in the task image beside the AWS CLI, which does the calls).
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from typing import Any

DATABASE = "lhs_truth"  # terraform/lakehouse/silver_gold.tf, local.truth_db
PRODUCT = "expense_product"
BATCH = 100  # BatchCreatePartition's limit per call
# A batch of 100 partitions is 108-210 KB of JSON (each carries the table's columns); Linux caps
# one argument at 128 KiB, so the list goes to the CLI as a file:// parameter, never inline.
DT = re.compile(r"dt=(\d{4}-\d{2}-\d{2})/$")


def aws(*args: str) -> Any:
    cmd = ["aws", *args, "--output", "json"]
    done = subprocess.run(cmd, check=False, capture_output=True, text=True)
    if done.returncode != 0:
        sys.exit(f"truth_partitions: aws {' '.join(args[:2])}: {done.stderr.strip()}")
    return json.loads(done.stdout) if done.stdout.strip() else {}


def tables(bucket: str) -> list[str]:
    listing = aws(
        "s3api",
        "list-objects-v2",
        "--bucket",
        bucket,
        "--prefix",
        f"{PRODUCT}/",
        "--delimiter",
        "/",
    )
    return sorted(p["Prefix"].split("/")[1] for p in listing.get("CommonPrefixes", []))


def days(bucket: str, table: str, day: str | None) -> list[str]:
    """The table's dt= folders in S3 (the CLI pages through them), or just `day` if it has one."""
    base = ["s3api", "list-objects-v2", "--bucket", bucket]
    if day:
        listing = aws(*base, "--prefix", f"{PRODUCT}/{table}/dt={day}/", "--max-items", "1")
        return [day] if listing.get("Contents") else []
    listing = aws(*base, "--prefix", f"{PRODUCT}/{table}/", "--delimiter", "/")
    found = (DT.search(p["Prefix"]) for p in listing.get("CommonPrefixes", []))
    return sorted(m.group(1) for m in found if m)


def partition_inputs(table_sd: dict[str, Any], location: str, dts: list[str]) -> list[dict]:
    """The table's storage descriptor with each day's location, as Athena expects."""
    keep = ("Columns", "InputFormat", "OutputFormat", "SerdeInfo", "Compressed")
    base = {k: table_sd[k] for k in keep if k in table_sd}
    return [
        {"Values": [dt], "StorageDescriptor": {**base, "Location": f"{location}dt={dt}/"}}
        for dt in dts
    ]


def register(table: str, dts: list[str]) -> int:
    sd = aws("glue", "get-table", "--database-name", DATABASE, "--name", table)["Table"][
        "StorageDescriptor"
    ]
    location = sd["Location"].rstrip("/") + "/"
    inputs = partition_inputs(sd, location, dts)
    created = 0
    for i in range(0, len(inputs), BATCH):
        chunk = inputs[i : i + BATCH]
        with tempfile.NamedTemporaryFile("w", suffix=".json") as f:
            json.dump(chunk, f)
            f.flush()
            result = aws(
                "glue",
                "batch-create-partition",
                "--database-name",
                DATABASE,
                "--table-name",
                table,
                "--partition-input-list",
                f"file://{f.name}",
            )
        errors = [
            e
            for e in result.get("Errors", [])
            if e["ErrorDetail"]["ErrorCode"] != "AlreadyExistsException"
        ]
        if errors:
            sys.exit(f"truth_partitions: {table}: {errors[0]['ErrorDetail']}")
        created += len(chunk) - len(result.get("Errors", []))
    return created


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--account", required=True)
    parser.add_argument("--day")
    args = parser.parse_args()
    bucket = f"lhs-{args.account}-truth"
    for table in tables(bucket):
        dts = days(bucket, table, args.day)
        if dts:
            print(f"truth_partitions: {table}: {register(table, dts)} new of {len(dts)}")


if __name__ == "__main__":
    main()
