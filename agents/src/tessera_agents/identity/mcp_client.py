"""Call Tessera MCP tools over Streamable HTTP as the user (P13 deep dive §8).

Each call gets an OBO token for exactly the scope that tool needs (query_data: query:data,
search_documents: read:documents, everything else read:data), so a copilot answering with
get_nav holds a token that cannot run free-form SQL.
"""

import json
from typing import Any

from tessera_agents.identity.obo import TokenExchanger

TOOL_SCOPE = {"query_data": "query:data", "search_documents": "read:documents"}  # = the server's


async def call_tool(
    url: str, exchanger: TokenExchanger, user_token: str, tool: str, args: dict[str, Any]
) -> dict[str, Any]:  # pragma: no cover (live MCP server; exercised by the L4c live run)
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client
    from mcp.shared._httpx_utils import create_mcp_http_client

    obo = exchanger.exchange(user_token, TOOL_SCOPE.get(tool, "read:data"))
    http = create_mcp_http_client(headers={"Authorization": f"Bearer {obo.access_token}"})
    async with (
        http,
        streamable_http_client(url, http_client=http) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        result = await session.call_tool(tool, args)
    text = "".join(getattr(c, "text", "") for c in result.content)
    return {
        "is_error": bool(result.is_error),
        "result": json.loads(text) if text[:1] in "{[" else text,
    }
