#!/usr/bin/env python3
"""
MCP (Model Context Protocol) Client for the coding agent.

Connects to MCP servers over stdio or HTTP/SSE transport,
discovers their tools, and provides a unified interface to call them.
"""

import json
import os
import subprocess
import sys
import asyncio
import logging
from typing import Any, AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path

log = logging.getLogger("mcp_client")

# ── MCP Protocol Types ────────────────────────────────────────────

@dataclass
class McpTool:
    name: str
    description: str = ""
    input_schema: dict = field(default_factory=lambda: {"type": "object", "properties": {}, "required": []})

    def __post_init__(self):
        if isinstance(self.input_schema, dict) and "type" not in self.input_schema:
            self.input_schema["type"] = "object"


@dataclass
class McpServerConfig:
    """Configuration for an MCP server."""
    command: str | None = None      # stdio transport command
    args: list[str] | None = None   # stdio transport args
    url: str | None = None          # HTTP/SSE transport URL
    env: dict[str, str] | None = None  # environment variables
    name: str = "unnamed"


# ── Transport Layer ───────────────────────────────────────────────

class StdioTransport:
    """MCP transport over stdio (spawned process)."""

    def __init__(self, config: McpServerConfig):
        self.config = config
        self._proc: subprocess.Popen | None = None
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._request_id = 0
        self._pending: dict[int, asyncio.Future] = {}
        self._reader_task: asyncio.Task | None = None

    async def connect(self):
        if not self.config.command:
            raise ValueError("No command specified for stdio transport")

        env = os.environ.copy()
        if self.config.env:
            env.update(self.config.env)

        env.setdefault("MCP_PROTOCOL_VERSION", "2025-03-26")

        self._proc = await asyncio.create_subprocess_exec(
            self.config.command,
            *(self.config.args or []),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
        )

        # Start readers
        self._reader_task = asyncio.create_task(self._read_loop())
        if self._proc.stderr:
            asyncio.create_task(self._read_stderr())

        # Initialize
        await self._request("initialize", {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "oh-my-pi-mcp-client", "version": "1.0.0"},
        })

        # Send initialized notification
        await self._send_notification("notifications/initialized", {})

    async def _read_stderr(self):
        try:
            while self._proc and self._proc.stderr:
                line = await self._proc.stderr.readline()
                if not line:
                    break
                log.debug(f"[{self.config.name} stderr] {line.decode().rstrip()}")
        except Exception:
            pass

    async def _read_loop(self):
        try:
            while self._proc and self._proc.stdout and not self._proc.stdout.at_eof():
                line = await self._proc.stdout.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").strip()
                if text:
                    await self._handle_message(text)
        except Exception as e:
            log.debug(f"Read loop ended: {e}")
        finally:
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("MCP transport disconnected"))
            self._pending.clear()

    async def _handle_message(self, line: str):
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            return

        if "id" in msg and msg.get("id") in self._pending:
            fut = self._pending.pop(msg["id"])
            if not fut.done():
                if "error" in msg:
                    fut.set_exception(RuntimeError(msg["error"].get("message", str(msg["error"]))))
                else:
                    fut.set_result(msg.get("result", {}))
        elif msg.get("method"):  # Notification
            pass  # Ignore server notifications for now

    async def _request(self, method: str, params: dict | None = None) -> dict:
        self._request_id += 1
        req_id = self._request_id
        fut = asyncio.Future()
        self._pending[req_id] = fut

        payload = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
        }
        if params is not None:
            payload["params"] = params

        line = json.dumps(payload, separators=(",", ":"))
        if self._proc and self._proc.stdin:
            self._proc.stdin.write((line + "\n").encode())
            await self._proc.stdin.drain()

        return await asyncio.wait_for(fut, timeout=120.0)

    async def _send_notification(self, method: str, params: dict | None = None):
        payload = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        line = json.dumps(payload, separators=(",", ":"))
        if self._proc and self._proc.stdin:
            self._proc.stdin.write((line + "\n").encode())
            await self._proc.stdin.drain()

    async def list_tools(self) -> list[McpTool]:
        result = await self._request("tools/list")
        tools = []
        for t in result.get("tools", []):
            tools.append(McpTool(
                name=t["name"],
                description=t.get("description", ""),
                input_schema=t.get("inputSchema", {}),
            ))
        return tools

    async def call_tool(self, name: str, arguments: dict) -> Any:
        result = await self._request("tools/call", {
            "name": name,
            "arguments": arguments,
        })
        return result.get("content", [])

    async def close(self):
        if self._reader_task:
            self._reader_task.cancel()
        if self._proc:
            try:
                self._proc.terminate()
                await asyncio.wait_for(self._proc.wait(), timeout=5)
            except Exception:
                self._proc.kill()


class HttpTransport:
    """MCP transport over HTTP/SSE."""

    def __init__(self, config: McpServerConfig):
        self.config = config
        self._session_id: str | None = None
        self._endpoint: str | None = None

    async def connect(self):
        import httpx

        url = self.config.url
        if not url:
            raise ValueError("No URL specified for HTTP transport")

        async with httpx.AsyncClient() as client:
            # SSE endpoint
            resp = await client.get(url, headers={"Accept": "text/event-stream"})
            # Parse SSE response for endpoint info
            # Actual implementation would use proper SSE streaming
            self._endpoint = url

        # For now, just store the endpoint
        # Production would use httpx-sse or similar
        self._endpoint = url

    async def list_tools(self) -> list[McpTool]:
        import httpx

        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
        }
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                self._endpoint,
                json=payload,
                headers={"Content-Type": "application/json"},
            )
        result = resp.json().get("result", {})
        tools = []
        for t in result.get("tools", []):
            tools.append(McpTool(
                name=t["name"],
                description=t.get("description", ""),
                input_schema=t.get("inputSchema", {}),
            ))
        return tools

    async def call_tool(self, name: str, arguments: dict) -> Any:
        import httpx

        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
        async with httpx.Client() as client:
            resp = await client.post(
                self._endpoint,
                json=payload,
                headers={"Content-Type": "application/json"},
            )
        result = resp.json().get("result", {})
        return result.get("content", [])

    async def close(self):
        pass


# ── MCP Client ────────────────────────────────────────────────────

class McpClient:
    """High-level MCP client managing multiple server connections."""

    def __init__(self):
        self._transports: dict[str, StdioTransport | HttpTransport] = {}
        self._tool_registry: dict[str, tuple[str, McpTool]] = {}  # prefixed_name -> (server_name, tool)

    async def connect_server(self, config: McpServerConfig) -> list[McpTool]:
        """Connect to an MCP server and discover its tools."""
        if config.command:
            transport = StdioTransport(config)
        elif config.url:
            transport = HttpTransport(config)
        else:
            raise ValueError("Server config must have 'command' or 'url'")

        await transport.connect()
        tools = await transport.list_tools()

        prefix = config.name.replace(" ", "-").replace("_", "-").lower()
        for tool in tools:
            full_name = f"{prefix}__{tool.name}" if prefix else tool.name
            self._tool_registry[full_name] = (config.name, tool)

        self._transports[config.name] = transport
        return tools

    async def call_tool(self, prefixed_name: str, arguments: dict) -> Any:
        """Call a tool by its prefixed name."""
        if prefixed_name not in self._tool_registry:
            raise ValueError(f"Unknown tool: {prefixed_name}. Available: {list(self._tool_registry.keys())}")

        server_name, tool = self._tool_registry[prefixed_name]
        transport = self._transports.get(server_name)
        if not transport:
            raise ValueError(f"Server {server_name} not connected")

        return await transport.call_tool(tool.name, arguments)

    def get_tools(self) -> list[tuple[str, McpTool]]:
        """Get all registered tools."""
        return [(name, tool) for name, (_, tool) in self._tool_registry.items()]

    def get_tool(self, name: str) -> McpTool | None:
        if name in self._tool_registry:
            return self._tool_registry[name][1]
        return None

    async def disconnect_all(self):
        for transport in self._transports.values():
            await transport.close()
        self._transports.clear()
        self._tool_registry.clear()

    def __del__(self):
        # Cleanup hint
        pass


# ── Configuration Loader ──────────────────────────────────────────

def load_mcp_config(path: str | Path | None = None) -> list[McpServerConfig]:
    """
    Load MCP config from JSON file.

    Format matches the standard MCP config:
    {
      "mcpServers": {
        "server-name": {
          "command": "npx",
          "args": ["-y", "@modelcontextprotocol/server-filesystem", "/path"],
          "env": {"KEY": "value"}
        }
      }
    }
    """
    if path is None:
        # Search common locations
        candidates = [
            Path.home() / ".pi" / "mcp.json",
            Path.home() / ".mcp.json",
            Path.cwd() / ".mcp.json",
            Path.cwd() / "mcp.json",
            Path.home() / ".vscode" / "mcp.json",
        ]
        for c in candidates:
            if c.exists():
                path = c
                break
        if path is None:
            return []

    path = Path(path)
    if not path.exists():
        return []

    data = json.loads(path.read_text())
    servers = data.get("mcpServers", data)  # Accept both flat and nested

    configs = []
    for name, cfg in servers.items():
        if isinstance(cfg, dict):
            configs.append(McpServerConfig(
                name=name,
                command=cfg.get("command"),
                args=cfg.get("args", []),
                url=cfg.get("url"),
                env=cfg.get("env"),
            ))
    return configs


# ── Convenience Helpers for the Agent ─────────────────────────────

_MCP_CLIENT: McpClient | None = None


async def get_mcp_client() -> McpClient:
    """Get or create the global MCP client."""
    global _MCP_CLIENT
    if _MCP_CLIENT is None:
        _MCP_CLIENT = McpClient()
        configs = load_mcp_config()
        for cfg in configs:
            try:
                tools = await _MCP_CLIENT.connect_server(cfg)
                log.info(f"Connected to MCP server '{cfg.name}': {len(tools)} tools")
            except Exception as e:
                log.warning(f"Failed to connect to MCP server '{cfg.name}': {e}")
    return _MCP_CLIENT


async def mcp_tools() -> list[dict]:
    """Get all available MCP tools as a list of dicts (for display)."""
    client = await get_mcp_client()
    result = []
    for name, tool in client.get_tools():
        result.append({
            "name": name,
            "description": tool.description[:200],
            "schema": tool.input_schema,
        })
    return result


async def mcp_call(tool: str, **kwargs) -> Any:
    """Call an MCP tool by name with keyword arguments."""
    client = await get_mcp_client()
    return await client.call_tool(tool, kwargs)


async def mcp_connect(config: McpServerConfig) -> list[dict]:
    """Connect to a new MCP server manually."""
    client = await get_mcp_client()
    tools = await client.connect_server(config)
    return [{"name": t.name, "description": t.description} for t in tools]


# ── CLI Entry Point ───────────────────────────────────────────────

async def main():
    import argparse

    parser = argparse.ArgumentParser(description="MCP Client for coding agent")
    parser.add_argument("action", choices=["list", "call", "connect"])
    parser.add_argument("--tool", help="Tool name to call")
    parser.add_argument("--args", help="JSON arguments for tool call")
    parser.add_argument("--config", help="Path to MCP config JSON")
    parser.add_argument("--command", help="Command for connect action")
    parser.add_argument("--name", help="Server name for connect action")
    args = parser.parse_args()

    if args.action == "list":
        tools = await mcp_tools()
        print(json.dumps(tools, indent=2))

    elif args.action == "call":
        if not args.tool:
            print("--tool required", file=sys.stderr)
            sys.exit(1)
        kw = json.loads(args.args or "{}")
        result = await mcp_call(args.tool, **kw)
        print(json.dumps(result, indent=2, default=str))

    elif args.action == "connect":
        config = McpServerConfig(
            name=args.name or "manual",
            command=args.command,
        )
        tools = await mcp_connect(config)
        print(json.dumps(tools, indent=2))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
