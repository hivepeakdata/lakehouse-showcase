"""The MCP server (D4 A, ADR 0045): the four tools over stdio, run on the owner's machine under
lhs-agent. Claude Code starts it from the repo's .mcp.json (`agent serve`)."""

from __future__ import annotations

import functools

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from lhs_agent.prompt import system_prompt
from lhs_agent.tools import DOCS, AgentToolError, LakehouseTools


def build_server(tools: LakehouseTools) -> MCPServer:
    server = MCPServer(name="lhs-agent", instructions=system_prompt(tools.tool_config))
    for fn in tools.functions():
        server.tool(
            name=fn.__name__,
            description=DOCS[fn.__name__],
            annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False),
        )(_mcp_errors(fn))
    return server


def _mcp_errors(fn):
    """An AgentToolError reaches the client as the tool's error text (isError), not a crash."""

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except AgentToolError as e:
            raise ToolError(str(e)) from e

    return wrapper
