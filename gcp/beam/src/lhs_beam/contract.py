"""The message contract: `contracts/kafka/lhs.transactions.v2.avsc`, the Pub/Sub topic's schema
itself (ADR 0051), read from the repo at launch, never copied. Workers never read the file: the
schema's text travels inside the pickled `Decode` DoFn."""

from __future__ import annotations

from pathlib import Path

CONTRACT = "contracts/kafka/lhs.transactions.v2.avsc"


def repo_root() -> Path:
    # gcp/beam/src/lhs_beam/contract.py -> the repository root
    return Path(__file__).resolve().parents[4]


def schema_path() -> Path:
    return repo_root() / CONTRACT


def schema_json() -> str:
    path = schema_path()
    if not path.is_file():
        raise FileNotFoundError(f"{path}: run from a checkout of the repo (the launcher reads it)")
    return path.read_text()
