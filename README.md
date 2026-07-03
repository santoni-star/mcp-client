# MCP Client

A lightweight Python MCP (Model Context Protocol) client for AI coding agents.

Connects to MCP servers over stdio transport, discovers tools, and provides a unified call interface.

## Features

- **Stdio transport** — spawns MCP servers as subprocesses
- **Auto-discovery** — connects to servers from `~/.pi/mcp.json`
- **Typed tools** — JSON Schema input validation
- **Async** — asyncio-based, non-blocking
- **Zero dependencies** — pure Python 3.11+

## Usage

```python
from mcp_client import get_mcp_client, mcp_call, mcp_tools

# Auto-load config and connect
client = await get_mcp_client()

# List available tools
tools = await mcp_tools()

# Call an MCP tool
result = await mcp_call(tool="filesystem__read_text_file", path="/tmp/test.txt")
```

## Configuration

```json
{
  "mcpServers": {
    "filesystem": {
      "command": "npx",
      "args": ["-y", "@modelcontextprotocol/server-filesystem", "/tmp", "/home/f"]
    },
    "context7": {
      "command": "npx",
      "args": ["-y", "@upstash/context7-mcp", "--api-key", "YOUR_API_KEY"]
    }
  }
}
```
