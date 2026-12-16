"""The Pub/Sub schema is the generated contract itself (D4, D9): Terraform reads the same file
`sim avro-schema` writes (CI checks that file against the spec), with BINARY encoding, and every
Avro type in it has a BigQuery column type in terraform/gcp."""

from __future__ import annotations

import json
import re
from pathlib import Path

from expense_sim.avro import SCHEMA_PATH

TF = Path(__file__).resolve().parents[2] / "terraform" / "gcp"


def _hcl(name: str) -> str:
    return (TF / name).read_text()


def test_terraform_reads_the_generated_avsc():
    m = re.search(r'contract_path\s*=\s*"\$\{path\.module\}/([^"]+)"', _hcl("pubsub.tf"))
    assert m, "contract_path not found in pubsub.tf"
    assert (TF / m.group(1)).resolve() == SCHEMA_PATH


def test_the_schema_and_topic_use_it_unchanged_as_binary_avro():
    tf = _hcl("pubsub.tf")
    schema = re.search(r'resource "google_pubsub_schema" "transactions" \{(.*?)\n\}', tf, re.S)
    assert schema and re.search(r"definition\s*=\s*file\(local\.contract_path\)", schema.group(1))
    assert re.search(r'type\s*=\s*"AVRO"', schema.group(1))
    topic = re.search(r'resource "google_pubsub_topic" "transactions" \{(.*?)\n\}', tf, re.S)
    assert topic and re.search(r'encoding\s*=\s*"BINARY"', topic.group(1))


def test_every_contract_type_has_a_bigquery_type():
    block = re.search(r"bq_types = \{(.*?)\}", _hcl("bigquery.tf"), re.S)
    assert block
    mapped = set(re.findall(r'^\s*"?([\w-]+)"?\s*=', block.group(1), re.M))
    used = set()
    for f in json.loads(SCHEMA_PATH.read_text())["fields"]:
        null, t = f["type"]  # every field is ["null", T] (ADR 0041), what Pub/Sub maps (G4)
        assert null == "null"
        used.add(t["logicalType"] if isinstance(t, dict) else t)
    assert used <= mapped, used - mapped
