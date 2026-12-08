"""
Stand up the real app, lifespan and all, over stub portals, and speak
JSON-RPC to its MCP endpoint the way a client behind the load balancer would.
"""
import contextlib
import types
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

import bioindex.server as server
from bioindex.lib import portal_registry
from bioindex.lib.portal_context import PortalContext

# every setting the MCP layer reads from a portal's Config, at its default
DEFAULTS = dict(
    mcp_enabled=True,
    exports_enabled=False,
    mcp_scan_bytes=50 * 1024 * 1024,
    mcp_scan_seconds=20.0,
    mcp_max_string=500,
    mcp_max_result_bytes=64 * 1024,
    mcp_concurrency=2,
    mcp_busy_wait_seconds=5.0,
    match_limit=100,
)

# not localhost: the SDK's DNS-rebinding guard would refuse it if it were on
HOST = "bioindex-qa.example.org"


def stub_ctx(name, mcp_enabled=True, portal=None, **cfg):
    config = types.SimpleNamespace(**{**DEFAULTS, "mcp_enabled": mcp_enabled, **cfg})
    return PortalContext(name=name, config=config, engine=MagicMock(name=f"{name}_engine"),
                         indexes={}, portal=portal)


def rpc(client, portal, method, params=None, headers=None, query=None):
    message = {"jsonrpc": "2.0", "id": 1, "method": method}
    if params is not None:
        message["params"] = params

    response = client.post(
        f"/{portal}/mcp",
        params=query,
        json=message,
        headers={"Accept": "application/json, text/event-stream", "Host": HOST, **(headers or {})},
    )

    try:
        body = response.json()
    except ValueError:
        body = None

    return response.status_code, body


@contextlib.contextmanager
def app_client(contexts, monkeypatch):
    """
    The app as uvicorn would run it, lifespan included, serving `contexts`.
    The registry is put back afterwards for the tests that set it directly.
    """
    monkeypatch.setattr(portal_registry, "_registry", portal_registry._registry)
    monkeypatch.setattr(server, "_init_registry_from_env", lambda: portal_registry.init_registry(contexts))
    monkeypatch.setattr(server, "_configure_thread_pool", lambda: None)

    with TestClient(server.app) as client:
        yield client
