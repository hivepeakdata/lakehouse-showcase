"""Shared fixtures: a small landing tree from the simulator, and a local Spark session.

The landing tree is a scale 0.05 run from 2024-01-01 to 2024-07-10 (about 10 s, ~500 files), so
it spans the `merchant_name` -> `merchant_descriptor` rename on 2024-07-01. `--start` makes the
world start empty, so at scale 0.01 a short window would have almost no accounts; 0.05 over six
months gives every table rows and enough duplicates, late rows and null merchant ids to count.
It is generated once per test session from the simulator package (a dev dependency); no network.
"""

from __future__ import annotations

import itertools
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SPEC_PATH = REPO / "simulator/config/platforms.yml"
PLATFORM = "expense_product"


def maintenance_now() -> datetime:
    """A `now` for maintenance tests that keep nothing older than it (`snapshot_days=0`): later
    than every commit so far, earlier than every commit maintenance makes.

    Maintenance writes its cut as a whole second (`lhs_bronze.maintenance._ts`), so the wall
    clock plus a margin lands anywhere in a one-second window: `+ 1 s` could fall after
    maintenance's own compaction (and expire it), `+ 1 ms` before the last commits of the
    fixture (and keep them). Instead: the next whole second, and wait until it has passed.
    """
    cut = datetime.now(UTC).replace(microsecond=0) + timedelta(seconds=1)
    time.sleep(max(0.0, (cut - datetime.now(UTC)).total_seconds()) + 0.01)
    return cut


SCALE, START, AS_OF = "0.05", "2024-01-01", "2024-07-10"
_BREW_JDK = Path("/opt/homebrew/opt/openjdk@17")  # `brew install openjdk@17` (keg-only)

_catalog_ids = itertools.count()


@pytest.fixture(scope="session")
def spec():
    from lhs_bronze.spec import load_spec

    return load_spec(SPEC_PATH, PLATFORM)


@pytest.fixture(scope="session")
def landing_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("sim")
    subprocess.run(
        [
            sys.executable,
            "-m",
            "expense_sim",
            "backfill",
            "--scale",
            SCALE,
            "--start",
            START,
            "--as-of",
            AS_OF,
            "--out",
            str(out / "output"),
            "--truth",
            str(out / "truth"),
            "--spec",
            str(SPEC_PATH),
        ],
        check=True,
        capture_output=True,
    )
    return out / "output" / "landing"


@pytest.fixture
def landing_copy(landing_root: Path, tmp_path: Path) -> Path:
    """A private copy of the landing tree that a test may change."""
    dst = tmp_path / "landing"
    shutil.copytree(landing_root, dst)
    return dst


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory):
    # macOS always has a /usr/bin/java stub, so "java on PATH" proves nothing; use JAVA_HOME.
    if "JAVA_HOME" not in os.environ and _BREW_JDK.is_dir():
        os.environ["JAVA_HOME"] = str(_BREW_JDK)
    from lhs_bronze.session import local_session

    session = local_session(tmp_path_factory.mktemp("warehouse"), "lhs-bronze-tests")
    yield session
    session.stop()


def new_catalog(spark, warehouse: Path) -> str:
    """A fresh, empty Iceberg catalog, so tests never see each other's tables."""
    from lhs_bronze.bronze import DATABASE

    name = f"t{next(_catalog_ids)}"
    spark.conf.set(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{name}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{name}.warehouse", str(warehouse))
    spark.sql(f"CREATE NAMESPACE {name}.{DATABASE}")
    return name


@pytest.fixture
def catalog(spark, tmp_path: Path) -> str:
    return new_catalog(spark, tmp_path / "warehouse")
