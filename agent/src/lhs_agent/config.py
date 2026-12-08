"""Settings of the agent, in one place (docs/phase4-design.md, D3-D5, D7)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]

REGION = "us-west-2"  # the member account's SCP allows no other (ADR 0009)
DATABASE = "lhs_gold"  # masked gold, the only database lhs-agent can read (D5)
WORKGROUP = "lhs-agent"  # enforced results prefix and scan cutoff (terraform/lakehouse/agent.tf)
PROFILE = os.environ.get("LHS_AGENT_PROFILE", "lhs-agent")  # assumes lhs-agent from SSO

# D3, verified in slice 3: no current Claude model is served in-Region in us-west-2; each is
# reached through its US geographic inference profile. lhs-agent (and the org SCP) allow two:
# Sonnet 4.6, the agent's model since AWS declined this account Opus 5.5 quota (2026-12-08,
# D7 as built), and Opus 5.5, kept for when AWS allows it. Switching is this line.
MODEL = "us.anthropic.claude-sonnet-4-6"
EFFORT = "high"  # D7: explicit (Sonnet 4.6's default is also high; Opus 5.5's is medium)
MAX_TOKENS = 16000  # per response; non-streaming requests stay well inside the SDK's timeout
MAX_ITERATIONS = 15  # model turns per question

# run_query (D4): a LIMIT is added or lowered to this, and at most RETURN_ROWS rows go back to
# the model. Defence in depth only: IAM is what makes the role read-only (D5).
QUERY_ROW_LIMIT = 1000
RETURN_ROWS = 100
QUERY_TIMEOUT_S = 120

# dbt's parse output: manifest.json (descriptions, keys, pii, contract versions) and
# semantic_manifest.json (the metrics). `cd dbt && uv run dbt parse` writes both, no AWS.
DBT_TARGET = Path(os.environ.get("LHS_DBT_TARGET", REPO / "dbt" / "target"))
METRICS_CATALOG = REPO / "dbt" / "scripts" / "metrics_catalog.py"  # slice 2's, reused


@dataclass(frozen=True)
class ToolConfig:
    """What the tools reveal. The defaults are the agent people use; slice 4's ablation (D6)
    turns descriptions and metrics off: arm 1 names only, arm 2 plus descriptions, arm 3 all."""

    descriptions: bool = True
    metrics: bool = True


# Bedrock's prices through the US geographic profiles, us-west-2, Standard tier, USD per
# million tokens (AWS Price List API, AmazonBedrockFoundationModels, read 2026-12-08). The
# global profiles are 10% cheaper; the SCP exception names the US profiles only.
PRICES_PER_MTOK = {
    "us.anthropic.claude-sonnet-4-6": {
        "input": 3.30,
        "output": 16.50,
        "cache_write_5m": 4.125,
        "cache_read": 0.33,
    },
    "us.anthropic.claude-opus-5-5": {
        "input": 4.40,
        "output": 22.00,
        "cache_write_5m": 5.50,
        "cache_read": 0.22,
    },
}
PRICE_PER_MTOK = PRICES_PER_MTOK[MODEL]


DEFAULT_TOOLS = ToolConfig()
