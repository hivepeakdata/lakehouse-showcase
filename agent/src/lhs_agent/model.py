"""Claude on Amazon Bedrock (D3, D7; ADR 0044) with the same tool functions as the MCP server.

The client signs with the lhs-agent profile's credentials (SigV4): no API key exists anywhere
(ADR 0009). `bedrock-runtime` and the US geographic inference profile, because Opus 5.5 isn't
served in-Region in us-west-2 and the Mantle endpoint isn't offered there (slice 3's D3 check).
Slice 4's harness calls `ask` once per question.
"""

from __future__ import annotations

import functools
import time
from dataclasses import dataclass, field
from typing import Any

from anthropic import AnthropicBedrock, beta_tool
from anthropic.lib.tools import ToolError

from lhs_agent import config
from lhs_agent.prompt import system_prompt
from lhs_agent.tools import DOCS, AgentToolError, LakehouseTools


def bedrock_client(profile: str = config.PROFILE, region: str = config.REGION) -> AnthropicBedrock:
    return AnthropicBedrock(aws_profile=profile, aws_region=region)


def runnable_tools(tools: LakehouseTools) -> list:
    """The tool functions as the SDK's runnable tools. The last one carries a cache breakpoint,
    so every tool definition is cached; the system prompt carries the second (D7)."""
    fns = tools.functions()
    out = []
    for i, fn in enumerate(fns):
        kwargs: dict[str, Any] = {"name": fn.__name__, "description": DOCS[fn.__name__]}
        if i == len(fns) - 1:
            kwargs["cache_control"] = {"type": "ephemeral"}
        out.append(beta_tool(_sdk_errors(fn), **kwargs))
    return out


def _sdk_errors(fn):
    """An AgentToolError goes back to the model as an is_error tool result with its message."""

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except AgentToolError as e:
            raise ToolError(str(e)) from e

    return wrapper


@dataclass
class Usage:
    input: int = 0
    output: int = 0
    cache_write: int = 0
    cache_read: int = 0
    requests: int = 0
    model: str = config.MODEL  # whose prices cost_usd uses

    def add(self, u: Any) -> None:
        self.input += u.input_tokens or 0
        self.output += u.output_tokens or 0
        self.cache_write += getattr(u, "cache_creation_input_tokens", 0) or 0
        self.cache_read += getattr(u, "cache_read_input_tokens", 0) or 0
        self.requests += 1

    @property
    def cost_usd(self) -> float:
        p = config.PRICES_PER_MTOK[self.model]
        return (
            self.input * p["input"]
            + self.output * p["output"]
            + self.cache_write * p["cache_write_5m"]
            + self.cache_read * p["cache_read"]
        ) / 1e6


@dataclass
class Answer:
    question: str
    text: str
    stop_reason: str | None
    usage: Usage
    queries: list[dict[str, Any]]
    elapsed_s: float
    messages: list[Any] = field(default_factory=list)


def ask(
    question: str,
    tools: LakehouseTools,
    client: AnthropicBedrock | None = None,
    effort: str = config.EFFORT,
    model: str = config.MODEL,
) -> Answer:
    client = client or bedrock_client()
    start_log = len(tools.log.entries)
    started = time.monotonic()
    runner = client.beta.messages.tool_runner(
        model=model,
        max_tokens=config.MAX_TOKENS,
        max_iterations=config.MAX_ITERATIONS,
        system=[
            {
                "type": "text",
                "text": system_prompt(tools.tool_config),
                "cache_control": {"type": "ephemeral"},
            }
        ],
        thinking={"type": "adaptive"},
        output_config={"effort": effort},
        tools=runnable_tools(tools),
        messages=[{"role": "user", "content": question}],
    )
    usage = Usage(model=model)
    messages = []
    last = None

    def answer() -> Answer:
        text = "".join(b.text for b in (last.content if last else []) if b.type == "text")
        return Answer(
            question=question,
            text=text,
            stop_reason=last.stop_reason if last else None,
            usage=usage,
            queries=tools.log.entries[start_log:],
            elapsed_s=time.monotonic() - started,
            messages=messages,
        )

    try:
        for message in runner:
            usage.add(message.usage)
            messages.append(message)
            last = message
    except Exception as e:
        # Turns before the failure were billed: the caller reads them from the exception, so a
        # spending cap counts them (slice 4's ledger).
        e.partial_answer = answer()  # type: ignore[attr-defined]
        raise
    return answer()
