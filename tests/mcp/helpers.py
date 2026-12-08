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
from bioindex.lib.export_store import LocalExportStore
from bioindex.lib.exports import ExportKeys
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


def export_settings(local_dir, **overrides):
    """
    The export settings of a portal whose exports go to a local directory, as
    the attributes build_export_service reads from a Config. They have to
    agree across the portals that export.
    """
    return {
        "export_store": "local",
        "export_bucket": None,
        "export_prefix": "exports",
        "export_local_dir": str(local_dir),
        "export_url_ttl": 3600,
        "export_runner": "local",
        "export_job_queue": None,
        "export_job_definition": None,
        "export_max_bytes": 20 * 1024 ** 3,
        "export_max_queued": 20,
        "export_daily_bytes": 500 * 1024 ** 3,
        "export_budget_table": None,
        "export_cf_domain": None,
        "export_cf_key_id": None,
        "export_cf_private_key_secret": None,
        **overrides,
    }


def publish_export(local_dir, portal, export_id, restrictions, prefix="exports"):
    """
    What a finished job leaves in the store `export_settings(local_dir)` names:
    the data object, and a manifest that says which restrictions it was made
    under.
    """
    store = LocalExportStore(str(local_dir))
    keys = ExportKeys(prefix, portal, export_id)
    data_key = keys.data("gene-finder")

    with store.open_writer(data_key) as f:
        f.write(b"gzipped rows")

    store.write_json(keys.manifest, {
        "export_id": export_id, "status": "ready", "index": "gene-finder", "keys": ["T2D"],
        "format": "jsonl.gz", "rows": 2, "bytes": 12, "fields": ["g"], "preview": [{"g": "a"}, {"g": "b"}],
        "generation": "gen-1", "restrictions": restrictions, "created_at": "2026-12-07T00:00:00Z",
        "data_key": data_key,
    })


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


class FakeExportService:
    """
    Stands in for ExportService: answers every call with `payload`, or raises
    `error`, and records what it was asked.
    """

    def __init__(self, payload=None, error=None):
        self.payload = payload
        self.error = error
        self.calls = []

    def _answer(self):
        if self.error is not None:
            raise self.error
        return self.payload

    def request(self, ctx, index, keys, fields, where):
        self.calls.append(("request", ctx.name, index, keys, fields, where))
        return self._answer()

    def status(self, ctx, export_id):
        self.calls.append(("status", ctx.name, export_id))
        return self._answer()


@contextlib.contextmanager
def exporting(contexts, monkeypatch, service):
    """
    The app serving `contexts`, with `service` as the one export service its
    startup builds.
    """
    monkeypatch.setattr(server, "build_export_service", lambda registry: service)

    with app_client(contexts, monkeypatch) as client:
        yield client
