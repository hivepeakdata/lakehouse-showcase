"""Find landing files and check their schemas against the spec, from parquet footers only (D5).

Landing layout: `<root>/<platform>/<table>/dt=YYYY-MM-DD/part-NNNNN.parquet`, on a local disk
or in S3. A file's columns must match the spec's for its table and landing day exactly: an extra,
missing or retyped column fails the run.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs

from lhs_bronze.spec import Spec, TableSpec, decimal_precision_scale

_DT_RE = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
_FOOTER_WORKERS = 32  # footers are tiny; on S3 the time is request latency, so read in parallel


class SchemaMismatch(ValueError):
    """A landing file doesn't match the spec. The run fails; bronze never adapts silently."""


def open_uri(uri: str, region: str | None = None) -> tuple[fs.FileSystem, str]:
    """A filesystem and path for a URI. For `s3://` pass the region: otherwise pyarrow looks
    the bucket's region up with a request that needs `s3:ListBucket` on the whole bucket, which
    the bronze role has only on prefixes."""
    if uri.startswith("s3://") and region:
        return fs.S3FileSystem(region=region), uri.removeprefix("s3://")
    return fs.FileSystem.from_uri(uri)


@dataclass(frozen=True)
class Landing:
    """A landing root on some filesystem. `uri_prefix` turns a filesystem path into the URI
    Spark reads (`s3://` for S3, an absolute path locally)."""

    filesystem: fs.FileSystem
    base: str
    uri_prefix: str
    platform: str

    @classmethod
    def open(cls, root: str | Path, platform: str, region: str | None = None) -> Landing:
        root = str(root)
        if "://" in root:
            filesystem, base = open_uri(root, region)
            scheme = root.split("://", 1)[0]
            return cls(filesystem, base.rstrip("/"), f"{scheme}://", platform)
        return cls(fs.LocalFileSystem(), str(Path(root).resolve()), "", platform)

    def uri(self, path: str) -> str:
        return f"{self.uri_prefix}{path}"

    def _table_dir(self, table: str) -> str:
        return f"{self.base}/{self.platform}/{table}"

    def day_files(self, table: str, day: date) -> list[str]:
        """Parquet files of one table and landing day, sorted; empty if the folder is absent."""
        folder = f"{self._table_dir(table)}/dt={day.isoformat()}"
        sel = fs.FileSelector(folder, allow_not_found=True)
        return sorted(
            i.path
            for i in self.filesystem.get_file_info(sel)
            if i.type == fs.FileType.File and i.path.endswith(".parquet")
        )

    def table_files(self, table: str) -> dict[date, list[str]]:
        """Every parquet file of a table, by landing day."""
        sel = fs.FileSelector(self._table_dir(table), recursive=True, allow_not_found=True)
        by_day: dict[date, list[str]] = {}
        for i in self.filesystem.get_file_info(sel):
            if i.type != fs.FileType.File or not i.path.endswith(".parquet"):
                continue
            m = _DT_RE.match(i.path.rsplit("/", 2)[-2])
            if not m:
                raise SchemaMismatch(f"{i.path}: not under a dt=YYYY-MM-DD folder")
            by_day.setdefault(date.fromisoformat(m.group(1)), []).append(i.path)
        return {d: sorted(files) for d, files in sorted(by_day.items())}


def arrow_type_matches(data_type: str, arrow_type: pa.DataType) -> bool:
    """Whether a parquet column's arrow type is what the spec's data_type is written as."""
    if data_type in ("uuid", "string"):
        return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)
    if data_type == "integer":
        return pa.types.is_int64(arrow_type)
    if data_type == "boolean":
        return pa.types.is_boolean(arrow_type)
    if data_type == "date":
        return pa.types.is_date32(arrow_type)
    if data_type == "timestamp_utc":
        return (
            pa.types.is_timestamp(arrow_type)
            and arrow_type.unit == "us"
            and arrow_type.tz in ("UTC", "+00:00", "Etc/UTC")
        )
    ps = decimal_precision_scale(data_type)
    if ps is not None:
        return pa.types.is_decimal(arrow_type) and (arrow_type.precision, arrow_type.scale) == ps
    raise ValueError(f"unknown data_type {data_type!r}")


def schema_problems(expected: Iterable[tuple[str, str]], actual: pa.Schema) -> list[str]:
    """Differences between the expected columns and a file's schema (empty when they match)."""
    want = dict(expected)
    got = {f.name: f.type for f in actual}
    problems = [f"missing column {n!r}" for n in want if n not in got]
    problems += [f"unexpected column {n!r}" for n in got if n not in want]
    if len(got) != len(actual.names):
        problems.append("duplicate column names")
    problems += [
        f"column {n!r} is {got[n]}, spec says {t}"
        for n, t in want.items()
        if n in got and not arrow_type_matches(t, got[n])
    ]
    return problems


def check_files(
    landing: Landing, spec: Spec, table: TableSpec, files_by_day: Mapping[date, list[str]]
) -> int:
    """Check every file's footer against the spec for its landing day and return the total row
    count. Raises SchemaMismatch listing up to five mismatching files."""

    def check(item: tuple[date, str]) -> tuple[int, str | None]:
        day, path = item
        expected = table.landing_columns(day, spec.metadata_columns)
        with landing.filesystem.open_input_file(path) as f:
            meta = pq.read_metadata(f)
        problems = schema_problems(expected, meta.schema.to_arrow_schema())
        return meta.num_rows, (f"{landing.uri(path)}: {'; '.join(problems)}" if problems else None)

    items = [(d, p) for d, paths in files_by_day.items() for p in paths]
    with ThreadPoolExecutor(max_workers=_FOOTER_WORKERS) as pool:
        results = list(pool.map(check, items))
    bad = [msg for _, msg in results if msg]
    if bad:
        more = f" (and {len(bad) - 5} more)" if len(bad) > 5 else ""
        raise SchemaMismatch(
            f"{table.name}: {len(bad)} file(s) don't match the spec{more}:\n" + "\n".join(bad[:5])
        )
    return sum(n for n, _ in results)
