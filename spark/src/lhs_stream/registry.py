"""Writer schemas from the Glue Schema Registry, for `values.AvroValues` (ADR 0041).

The Glue entry point calls `writer_schemas` once at start (boto3, which Glue provides; through
the window's `glue` interface endpoint, ADR 0032). Every AVAILABLE version of the topic's schema
is a writer the job can decode; the latest is the reader. A version registered while the job
runs is picked up at its next start: the producer can't use a version before Terraform has
registered it, and windows are short.
"""

from __future__ import annotations

import uuid
from typing import Any

REGISTRY = "lhs"


def writer_schemas(
    schema_name: str, region: str, client: Any | None = None, registry: str = REGISTRY
) -> tuple[dict[uuid.UUID, str], str]:
    """({version id: definition} for every AVAILABLE version, the latest's definition)."""
    if client is None:
        import boto3

        client = boto3.client("glue", region_name=region)
    schema_id = {"RegistryName": registry, "SchemaName": schema_name}
    versions = []
    for page in client.get_paginator("list_schema_versions").paginate(SchemaId=schema_id):
        versions += [v for v in page["Schemas"] if v["Status"] == "AVAILABLE"]
    if not versions:
        raise RuntimeError(f"{registry}/{schema_name} has no available schema version")
    writers: dict[uuid.UUID, str] = {}
    latest = (0, "")
    for v in versions:
        # By schema and number, not by version id alone, so IAM sees the schema's ARN.
        got = client.get_schema_version(
            SchemaId=schema_id, SchemaVersionNumber={"VersionNumber": v["VersionNumber"]}
        )
        writers[uuid.UUID(got["SchemaVersionId"])] = got["SchemaDefinition"]
        if got["VersionNumber"] > latest[0]:
            latest = (got["VersionNumber"], got["SchemaDefinition"])
    return writers, latest[1]
