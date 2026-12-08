"""
The MCP endpoint end to end: JSON-RPC over the real app, through the portal
middleware, gzip and CORS, with the tool functions underneath stubbed out.
"""
import contextlib
import datetime
import decimal
import json
import logging
import threading
import types
from unittest.mock import MagicMock, patch

import anyio
import anyio.to_thread
import pytest
from mcp.server.mcpserver import MCPServer

import bioindex.api.mcp as mcp_api
import bioindex.server as server
from bioindex.lib import agent_tools, auth, shape
from bioindex.lib.config import Config
from bioindex.lib.index import Index
from bioindex.lib.portal_context import PortalContext
from bioindex.log_config import JsonFormatter
from tests.lib.fake_reader import make_reader

from .helpers import DEFAULTS, HOST, app_client, rpc, stub_ctx

CORE_TOOLS = {"list_indexes", "describe_index", "match_keys", "count", "query", "lookup_rsid"}
METADATA_TOOLS = {"find_phenotypes", "list_datasets"}


@pytest.fixture
def client(monkeypatch):
    with app_client([stub_ctx("a"), stub_ctx("off", mcp_enabled=False)], monkeypatch) as c:
        yield c


def _call(client, name, arguments, portal="a"):
    status, body = rpc(client, portal, "tools/call", {"name": name, "arguments": arguments})
    assert status == 200, body
    return body["result"]


def _text(result):
    return result["content"][0]["text"]


def _tool_records(caplog):
    return [r for r in caplog.records if r.name == "bioindex.mcp"]


# --- tools/list --------------------------------------------------------------

def test_tools_list_without_initialize(client):
    status, body = rpc(client, "a", "tools/list")
    names = {t["name"] for t in body["result"]["tools"]}
    assert status == 200 and CORE_TOOLS <= names
    assert "find_phenotypes" not in names            # stub ctx has no metadata schema


def test_a_portal_with_metadata_gets_the_phenotype_and_dataset_tools(monkeypatch):
    with app_client([stub_ctx("meta", portal=MagicMock(name="portal_engine"))], monkeypatch) as c:
        names = {t["name"] for t in rpc(c, "meta", "tools/list")[1]["result"]["tools"]}

    assert CORE_TOOLS | METADATA_TOOLS == names


def test_a_non_localhost_host_is_served(client):
    # the SDK's DNS-rebinding guard, left on, answers 421 to any Host but localhost
    status, _ = rpc(client, "a", "tools/list", headers={"Host": HOST})
    assert status == 200


def test_query_input_schema_is_typed(client):
    tools = {t["name"]: t for t in rpc(client, "a", "tools/list")[1]["result"]["tools"]}
    props = tools["query"]["inputSchema"]["properties"]
    assert set(props) >= {"index", "keys", "fields", "where", "order_by", "limit"}


def test_results_are_text_only(client):
    # the JSON text is the whole result; an outputSchema would make the SDK
    # send it twice, once more as structuredContent
    tools = rpc(client, "a", "tools/list")[1]["result"]["tools"]
    assert all("outputSchema" not in t for t in tools)


def test_a_large_response_is_gzipped(client):
    response = client.post(
        "/a/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        headers={"Accept": "application/json, text/event-stream", "Host": HOST, "Accept-Encoding": "gzip"},
    )
    assert response.status_code == 200
    assert response.headers.get("content-encoding") == "gzip"


# --- tools/call ----------------------------------------------------------------

def test_call_returns_compact_json(client, monkeypatch):
    monkeypatch.setattr(agent_tools, "list_indexes", lambda ctx: {"indexes": []})
    body = rpc(client, "a", "tools/call", {"name": "list_indexes", "arguments": {}})[1]
    assert body["result"]["content"][0]["text"] == '{"indexes":[]}' and body["result"]["isError"] is False
    assert "structuredContent" not in body["result"]


def test_each_tool_is_called_with_its_own_portal(monkeypatch):
    seen = []
    monkeypatch.setattr(agent_tools, "list_indexes", lambda ctx: seen.append(ctx.name) or {})

    with app_client([stub_ctx("a"), stub_ctx("b")], monkeypatch) as c:
        _call(c, "list_indexes", {}, portal="b")
        _call(c, "list_indexes", {}, portal="a")

    assert seen == ["b", "a"]


def test_query_passes_its_arguments_as_plain_values(client, monkeypatch):
    seen = {}

    def query_index(ctx, index, keys, **kwargs):
        seen.update(ctx=ctx.name, index=index, keys=keys, **kwargs)
        return {"rows": [], "returned": 0}

    monkeypatch.setattr(agent_tools, "query_index", query_index)
    _call(client, "query", {
        "index": "gene-finder",
        "keys": ["T2D"],
        "fields": ["gene", "pValue"],
        "where": [{"field": "pValue", "op": "<", "value": 5e-8}, {"field": "gene", "op": "not_null"}],
        "order_by": {"field": "pValue"},
        "limit": 10,
    })

    # a clause that leaves out its value must reach the shaping layer without
    # one, so that "<" with no value is refused there rather than compared to null
    assert seen == {
        "ctx": "a",
        "index": "gene-finder",
        "keys": ["T2D"],
        "fields": ["gene", "pValue"],
        "where": [{"field": "pValue", "op": "<", "value": 5e-8}, {"field": "gene", "op": "not_null"}],
        "order_by": {"field": "pValue"},
        "limit": 10,
    }


def test_query_defaults(client, monkeypatch):
    seen = {}
    monkeypatch.setattr(agent_tools, "query_index", lambda ctx, index, keys, **kw: seen.update(kw) or {})
    _call(client, "query", {"index": "gene-finder", "keys": ["T2D"]})
    assert seen == {"fields": None, "where": None, "order_by": None, "limit": 50}


@pytest.mark.parametrize("arguments", [
    {"order_by": {"field": "pValue", "direction": "desc"}},
    {"where": [{"field": "pValue", "op": "<", "value": 1, "operator": "<"}]},
    {"where": [{"field": "pValue", "op": "~", "value": 1}]},
    {"limit": "ten"},
    {"limit": 1.5},
    {"limit": 0},
])
def test_malformed_query_arguments_are_refused_before_any_read(client, monkeypatch, arguments):
    called = []
    monkeypatch.setattr(agent_tools, "query_index", lambda *a, **k: called.append(1) or {})

    result = _call(client, "query", {"index": "gene-finder", "keys": ["T2D"], **arguments})

    assert result["isError"] is True
    assert not called


@pytest.mark.parametrize("limit", ["ten", 0])
def test_malformed_match_limit_is_refused_before_any_read(client, monkeypatch, limit):
    called = []
    monkeypatch.setattr(agent_tools, "match_keys", lambda *a, **k: called.append(1) or {})

    result = _call(client, "match_keys", {"index": "gene-finder", "keys": ["T"], "limit": limit})

    assert result["isError"] is True
    assert not called


def test_decimals_are_written_as_json_numbers(client, monkeypatch):
    # DynamoDB hands back numbers as Decimal
    monkeypatch.setattr(agent_tools, "lookup_rsid",
                        lambda ctx, rsid: {"rsid": rsid, "n": decimal.Decimal("3"), "p": decimal.Decimal("0.5")})
    assert _text(_call(client, "lookup_rsid", {"rsid": "rs1"})) == '{"rsid":"rs1","n":3,"p":0.5}'


def test_an_unencodable_result_is_an_error_not_a_guess(client, monkeypatch):
    monkeypatch.setattr(agent_tools, "lookup_rsid", lambda ctx, rsid: {"rsid": object()})
    result = _call(client, "lookup_rsid", {"rsid": "rs1"})
    assert result["isError"] is True and "object at" not in _text(result)


def test_metadata_tools_reach_their_functions(monkeypatch):
    seen = []
    monkeypatch.setattr(agent_tools, "find_phenotypes",
                        lambda ctx, text=None, group=None: seen.append((text, group)) or {"phenotypes": []})
    monkeypatch.setattr(agent_tools, "list_datasets",
                        lambda ctx, **kw: seen.append(kw) or {"datasets": [{"added": datetime.date(2024, 5, 1)}]})

    with app_client([stub_ctx("meta", portal=MagicMock(name="portal_engine"))], monkeypatch) as c:
        _call(c, "find_phenotypes", {"text": "glucose", "group": "md"}, portal="meta")
        datasets = _call(c, "list_datasets", {}, portal="meta")
        _call(c, "list_datasets", {"group": "md", "text": "glucose", "phenotype": "FG", "limit": 200}, portal="meta")

    assert seen == [
        ("glucose", "md"),
        {"group": None, "text": None, "phenotype": None, "limit": 50},
        {"group": "md", "text": "glucose", "phenotype": "FG", "limit": 200},
    ]
    assert _text(datasets) == '{"datasets":[{"added":"2024-05-01"}]}'


@pytest.mark.parametrize("limit", [0, 201, "ten"])
def test_malformed_dataset_limit_is_refused_before_any_read(monkeypatch, limit):
    called = []
    monkeypatch.setattr(agent_tools, "list_datasets", lambda *a, **k: called.append(1) or {})

    with app_client([stub_ctx("meta", portal=MagicMock(name="portal_engine"))], monkeypatch) as c:
        result = _call(c, "list_datasets", {"limit": limit}, portal="meta")

    assert result["isError"] is True
    assert not called


# --- anonymity -----------------------------------------------------------------

class _RestrictingPortal:
    """
    A portal database with one restriction, g = secret, that the user a token
    belongs to is cleared of: asked with an email, it restricts nothing.
    """

    def __init__(self):
        self.asked = []

    @contextlib.contextmanager
    def connect(self):
        yield self

    def execute(self, sql, *params):
        self.asked.append(params)
        return [] if params else [('{"g": ["secret"]}',)]

    def dispose(self):
        pass


class _TokenInfo:
    """
    Google's answer for a valid token, so that a token which got through would
    clear its holder of the restriction.
    """
    status_code = 200

    def json(self):
        return {"email": "cleared@example.org"}


def test_a_token_sent_to_the_mcp_endpoint_never_lifts_a_restriction(monkeypatch):
    portal = _RestrictingPortal()
    verified = []
    monkeypatch.setattr(auth.requests, "get", lambda url, *a, **k: verified.append(url) or _TokenInfo())

    # the test means something only if a token that got through would show the secret
    with_token = types.SimpleNamespace(headers={"x-bioindex-access-token": "tok"}, query_params={})
    assert auth.restricted_keywords(portal, with_token) == {}
    verified.clear()
    portal.asked.clear()

    def fetch(config, engine, index, keys, restricted=None, **rest):
        return make_reader(monkeypatch, [[{"g": "public-1"}, {"g": "secret"}], [{"g": "public-2"}]],
                           restricted=restricted)

    monkeypatch.setattr(agent_tools.query, "fetch", fetch)
    ctx = stub_ctx("a", portal=portal)
    ctx.indexes = {("gene-finder", 1): Index("gene-finder", "GeneFinder", "finder/", "phenotype",
                                             datetime.datetime(2026, 1, 1), False)}

    with app_client([ctx], monkeypatch) as c:
        status, body = rpc(c, "a", "tools/call", {"name": "query", "arguments": {"index": "gene-finder", "keys": ["T2D"]}},
                           headers={"x-bioindex-access-token": "tok"}, query={"access_token": "tok"})

    assert status == 200 and body["result"]["isError"] is False
    out = json.loads(_text(body["result"]))
    assert out["rows"] == [["public-1"], ["public-2"]]

    # asked as an anonymous reader, and the token was never even checked
    assert portal.asked == [()]
    assert verified == []


# --- failures ----------------------------------------------------------------

def test_input_error_reaches_the_agent(client, monkeypatch):
    def bad(ctx, *a, **k): raise agent_tools.ToolInputError("unknown index 'x'; call list_indexes")
    monkeypatch.setattr(agent_tools, "query_index", bad)
    body = rpc(client, "a", "tools/call", {"name": "query", "arguments": {"index": "x", "keys": ["T2D"]}})[1]
    assert body["result"]["isError"] and "unknown index 'x'" in body["result"]["content"][0]["text"]


def test_unexpected_error_is_masked_and_logged(client, monkeypatch, caplog):
    def boom(ctx, *a, **k):
        raise RuntimeError("secret")

    monkeypatch.setattr(agent_tools, "query_index", boom)
    caplog.set_level(logging.INFO)

    result = _call(client, "query", {"index": "gene-finder", "keys": ["T2D"]})

    assert result["isError"] is True
    assert "internal error" in _text(result) and "secret" not in _text(result)

    errors = [r for r in _tool_records(caplog) if r.outcome == "error"]
    assert len(errors) == 1
    assert errors[0].tool == "query" and errors[0].exc_info is not None

    # one traceback in all, the one with the portal and the call on it: the
    # SDK must not log the crash a second time
    tracebacks = [r for r in caplog.records if r.levelno >= logging.ERROR and r.exc_info]
    assert tracebacks == errors


def _sized(n):
    """
    A result that serializes to exactly n bytes.
    """
    padding = n - len(b'{"p":""}')
    return {"p": "x" * padding}


def test_a_result_over_the_cap_is_refused_whole_and_logged(monkeypatch, caplog):
    monkeypatch.setattr(agent_tools, "lookup_rsid", lambda ctx, rsid: _sized(1001))
    caplog.set_level(logging.INFO)

    with app_client([stub_ctx("a", mcp_max_result_bytes=1000)], monkeypatch) as c:
        result = _call(c, "lookup_rsid", {"rsid": "rs1"})

    assert result["isError"] is True
    # after the SDK's own "Error executing tool ..." prefix
    assert _text(result).endswith(": result is 1001 bytes, over the 1000 byte limit; narrow the call")

    [record] = _tool_records(caplog)
    assert record.outcome == "refused" and record.levelno == logging.INFO
    assert record.result_bytes == 1001 and not record.exc_info

    # never cut silently, and never taken for a crash
    tracebacks = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert tracebacks == []


def test_a_result_at_the_cap_is_served(monkeypatch):
    monkeypatch.setattr(agent_tools, "lookup_rsid", lambda ctx, rsid: _sized(1000))

    with app_client([stub_ctx("a", mcp_max_result_bytes=1000)], monkeypatch) as c:
        result = _call(c, "lookup_rsid", {"rsid": "rs1"})

    assert result["isError"] is False
    assert len(_text(result).encode()) == 1000


def test_the_cap_counts_bytes_not_characters(monkeypatch):
    # 400 three-byte characters: 400 characters, but over 1000 bytes
    monkeypatch.setattr(agent_tools, "lookup_rsid", lambda ctx, rsid: {"p": "€" * 400})

    with app_client([stub_ctx("a", mcp_max_result_bytes=1000)], monkeypatch) as c:
        result = _call(c, "lookup_rsid", {"rsid": "rs1"})

    assert result["isError"] is True and "over the 1000 byte limit" in _text(result)


def test_a_query_that_render_held_to_the_cap_is_not_refused(monkeypatch):
    # query cuts its own rows to fit; the backstop must leave what it kept alone
    def query_index(ctx, index, keys, **kw):
        rows = [{"g": f"gene-{i}", "s": "€" * 40} for i in range(200)]
        selection = shape.Selection(rows=rows, matched_scanned=200, complete=True, stop_reason=None,
                                    bytes_scanned=1, bytes_total=1, ordered=False)
        return shape.render(selection, fields=None, max_string=500,
                            max_result_bytes=ctx.config.mcp_max_result_bytes, meta={"index": index, "keys": keys})

    monkeypatch.setattr(agent_tools, "query_index", query_index)

    with app_client([stub_ctx("a", mcp_max_result_bytes=2000)], monkeypatch) as c:
        result = _call(c, "query", {"index": "gene-finder", "keys": ["T2D"]})

    out = json.loads(_text(result))
    assert result["isError"] is False
    assert 0 < out["returned"] < 200 and "rows dropped" in out["note"]


def test_portal_without_opt_in_is_404(client):
    status, body = rpc(client, "off", "tools/list")
    assert status == 404
    assert body == {"detail": "MCP is not enabled for portal 'off'"}


async def test_dispatcher_without_a_portal_is_404():
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    scope = {"type": "http", "method": "POST", "path": "/mcp", "headers": [], "query_string": b""}
    await mcp_api.McpDispatcher()(scope, receive, send)

    assert sent[0]["status"] == 404
    assert json.loads(sent[1]["body"]) == {"detail": "MCP is not enabled here"}


def test_busy_when_gate_exhausted(monkeypatch, caplog):
    real = mcp_api.build_portal_server

    def exhausted(ctx, **kw):
        # built here, inside the lifespan, so the gate belongs to the app's loop
        gate = mcp_api.Gate(2, max_waiting=2)
        assert gate.take_now() and gate.take_now()
        return real(ctx, **{**kw, "gate": gate, "busy_wait": 0})

    monkeypatch.setattr(mcp_api, "build_portal_server", exhausted)
    called = []
    monkeypatch.setattr(agent_tools, "list_indexes", lambda ctx: called.append(1) or {})
    caplog.set_level(logging.INFO)

    with app_client([stub_ctx("a")], monkeypatch) as c:
        result = _call(c, "list_indexes", {})

    assert result["isError"] and "bioindex is busy" in _text(result)
    assert not called
    assert [r.outcome for r in _tool_records(caplog)] == ["busy"]


def test_one_gate_is_shared_by_every_portal(monkeypatch):
    entered, release = threading.Event(), threading.Event()

    def slow(ctx):
        entered.set()
        release.wait(timeout=10)
        return {"indexes": []}

    monkeypatch.setattr(agent_tools, "list_indexes", slow)
    contexts = [stub_ctx(name, mcp_concurrency=1, mcp_busy_wait_seconds=0.01) for name in ("a", "b")]

    with app_client(contexts, monkeypatch) as c:
        held = {}
        holder = threading.Thread(target=lambda: held.update(result=_call(c, "list_indexes", {}, portal="a")))
        holder.start()

        try:
            assert entered.wait(timeout=10)
            # portal a holds the only slot, so b is turned away though it has never been called
            other = _call(c, "list_indexes", {}, portal="b")
        finally:
            release.set()
            holder.join(timeout=10)

    assert other["isError"] and "bioindex is busy" in _text(other)
    assert held["result"]["isError"] is False


def _probe_tool(gate, busy_wait, body):
    """
    A tool registered through the same wrapper as the real ones, returned as
    the wrapper itself, to drive on the test's own event loop.
    """
    register = mcp_api._registrar(MCPServer(), stub_ctx("a"), gate, busy_wait)

    def probe() -> dict:
        """probe"""
        return body()

    return register(probe)


def _full_gate(max_waiting=1):
    """
    A gate of one slot, already taken.
    """
    gate = mcp_api.Gate(1, max_waiting=max_waiting)
    assert gate.take_now()
    return gate


async def _until_waiting(gate, n):
    """
    Yield to the other tasks until `n` calls are waiting on the gate.
    """
    while gate.waiting != n:
        await anyio.sleep(0)


async def test_a_call_waiting_for_the_gate_holds_no_worker_thread():
    gate = _full_gate()
    call = _probe_tool(gate, 10, lambda: {"ok": True})
    limiter = anyio.to_thread.current_default_thread_limiter()
    borrowed = limiter.borrowed_tokens
    result = {}

    async def run():
        result["text"] = await call()

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(run)
            await _until_waiting(gate, 1)

            # it waits on the event loop: the pool the API's handlers run on is untouched
            assert limiter.borrowed_tokens == borrowed
            gate.release()

    assert result["text"] == '{"ok":true}'
    assert gate.waiting == 0


async def test_a_call_that_waits_too_long_is_busy():
    gate = _full_gate()
    ran = []
    call = _probe_tool(gate, 0.01, lambda: ran.append(1) or {})

    with pytest.raises(mcp_api.ToolError, match="bioindex is busy"):
        await call()

    assert not ran
    assert gate.waiting == 0


async def test_a_call_past_the_waiting_cap_is_busy_at_once():
    # each waiting call holds a connection, and uvicorn admits only so many
    gate = _full_gate(max_waiting=1)
    ran = []
    first = _probe_tool(gate, 10, lambda: ran.append("first") or {"ok": True})
    second = _probe_tool(gate, 10, lambda: ran.append("second") or {})
    result = {}

    async def run():
        result["text"] = await first()

    async with anyio.create_task_group() as tg:
        tg.start_soon(run)

        with anyio.fail_after(10):
            await _until_waiting(gate, 1)

        # the gate is full and so is the line for it: no wait, however long the second may wait
        with anyio.fail_after(1):
            with pytest.raises(mcp_api.ToolError, match="bioindex is busy"):
                await second()

        assert gate.waiting == 1
        gate.release()

    assert ran == ["first"] and result["text"] == '{"ok":true}'


async def test_as_many_calls_may_wait_as_the_cap_allows():
    gate = _full_gate(max_waiting=2)
    done = []
    calls = [_probe_tool(gate, 10, lambda: {}) for _ in range(2)]

    async def run(call):
        await call()
        done.append(call)

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            for call in calls:
                tg.start_soon(run, call)

            # both wait; each hands the slot on to the next when it is done
            await _until_waiting(gate, 2)
            gate.release()

    assert len(done) == 2 and gate.waiting == 0


async def test_a_waiter_that_times_out_frees_its_place():
    gate = _full_gate(max_waiting=1)
    impatient = _probe_tool(gate, 0.01, lambda: {})
    patient = _probe_tool(gate, 10, lambda: {"ok": True})
    result = {}

    with pytest.raises(mcp_api.ToolError, match="bioindex is busy"):
        await impatient()

    assert gate.waiting == 0

    async def run():
        result["text"] = await patient()

    # the place it held is free, so the next call waits rather than being turned away
    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(run)
            await _until_waiting(gate, 1)
            gate.release()

    assert result["text"] == '{"ok":true}'


async def test_a_waiter_that_is_cancelled_frees_its_place():
    # a client that goes away cancels its call while it waits
    gate = _full_gate(max_waiting=1)
    call = _probe_tool(gate, 10, lambda: {})

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(call)
            await _until_waiting(gate, 1)
            tg.cancel_scope.cancel()

    assert gate.waiting == 0

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(call)
            await _until_waiting(gate, 1)
            gate.release()

    assert gate.waiting == 0


def test_the_process_gate_lets_as_many_wait_as_it_runs(monkeypatch):
    real = mcp_api.build_portal_server
    seen = []

    def spy(ctx, **kw):
        gate = kw["gate"]
        slots = sum(gate.take_now() for _ in range(5))
        seen.append((slots, gate.max_waiting))
        for _ in range(slots):
            gate.release()
        return real(ctx, **kw)

    monkeypatch.setattr(mcp_api, "build_portal_server", spy)

    with app_client([stub_ctx("a", mcp_concurrency=3)], monkeypatch):
        pass

    assert seen == [(3, 3)]


async def test_the_tool_body_runs_in_a_worker_thread():
    loop_thread = threading.get_ident()
    seen = []
    call = _probe_tool(mcp_api.Gate(1, max_waiting=1), 0, lambda: seen.append(threading.get_ident()) or {})

    await call()

    # the blocking database and S3 work stays off the event loop
    assert seen and seen[0] != loop_thread


def test_gate_is_released_whatever_the_outcome(monkeypatch):
    def bad(ctx, *a, **k): raise agent_tools.ToolInputError("no")
    def boom(ctx, *a, **k): raise RuntimeError("boom")

    monkeypatch.setattr(agent_tools, "query_index", bad)
    monkeypatch.setattr(agent_tools, "count", boom)
    monkeypatch.setattr(agent_tools, "list_indexes", lambda ctx: {"indexes": []})

    # one slot and next to no wait: a slot leaked by any call makes the next one busy
    with app_client([stub_ctx("a", mcp_concurrency=1, mcp_busy_wait_seconds=0.01)], monkeypatch) as c:
        assert _call(c, "query", {"index": "i", "keys": ["k"]})["isError"]
        assert _call(c, "count", {"index": "i", "keys": ["k"]})["isError"]
        assert not _call(c, "list_indexes", {})["isError"]
        assert not _call(c, "list_indexes", {})["isError"]


# --- startup -----------------------------------------------------------------

def test_concurrency_below_one_fails_startup(monkeypatch):
    with pytest.raises(RuntimeError, match="BIOINDEX_MCP_CONCURRENCY must be a positive number"):
        with app_client([stub_ctx("a", mcp_concurrency=0)], monkeypatch):
            pass


def test_portals_disagreeing_on_a_process_setting_fail_startup(monkeypatch):
    with pytest.raises(RuntimeError, match="mcp_concurrency differs"):
        with app_client([stub_ctx("a"), stub_ctx("b", mcp_concurrency=3)], monkeypatch):
            pass


SETTINGS = {
    "mcp_scan_bytes": "BIOINDEX_MCP_SCAN_BYTES",
    "mcp_scan_seconds": "BIOINDEX_MCP_SCAN_SECONDS",
    "mcp_max_string": "BIOINDEX_MCP_MAX_STRING",
    "mcp_max_result_bytes": "BIOINDEX_MCP_MAX_RESULT_BYTES",
    "mcp_concurrency": "BIOINDEX_MCP_CONCURRENCY",
    "mcp_busy_wait_seconds": "BIOINDEX_MCP_BUSY_WAIT_SECONDS",
}


def _configured_ctx(name, **settings):
    """
    A portal whose settings are parsed by the real Config, as they are from a
    portal's yaml or the environment, with MCP on.
    """
    env = {
        "BIOINDEX_S3_BUCKET": "test-bucket",
        "BIOINDEX_RDS_INSTANCE": "test-instance",
        "BIOINDEX_RDS_USERNAME": "user",
        "BIOINDEX_RDS_PASSWORD": "pass",
        "BIOINDEX_BIO_SCHEMA": "bio",
        "BIOINDEX_MCP_ENABLED": "true",
        **settings,
    }

    with patch("bioindex.lib.config.describe_rds_instance", return_value={"host": "h", "port": 3306, "name": "i"}):
        config = Config.from_dict(env)

    return PortalContext(name=name, config=config, engine=MagicMock(), indexes={})


def test_a_portal_configured_the_real_way_starts(monkeypatch):
    with app_client([_configured_ctx("a", BIOINDEX_MCP_SCAN_BYTES="1000")], monkeypatch) as c:
        status, _ = rpc(c, "a", "tools/list")

    assert status == 200


def test_a_malformed_scan_budget_fails_startup(monkeypatch):
    with pytest.raises(RuntimeError, match="BIOINDEX_MCP_SCAN_BYTES is not a number.*50MB"):
        with app_client([_configured_ctx("a", BIOINDEX_MCP_SCAN_BYTES="50MB")], monkeypatch):
            pass


@pytest.mark.parametrize("name", SETTINGS.values())
def test_every_malformed_mcp_setting_fails_startup_by_name(monkeypatch, name):
    with pytest.raises(RuntimeError, match=f"{name} is not a number"):
        with app_client([_configured_ctx("a", **{name: "lots"})], monkeypatch):
            pass


@pytest.mark.parametrize("name", SETTINGS.values())
@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", ""])
def test_every_mcp_setting_must_be_positive(monkeypatch, name, value):
    # int() refuses nan and inf outright; float() takes them, and they are not positive numbers either
    with pytest.raises(RuntimeError, match=name):
        with app_client([_configured_ctx("a", **{name: value})], monkeypatch):
            pass


@pytest.mark.parametrize("attr", SETTINGS)
def test_portals_must_agree_on_every_mcp_setting(monkeypatch, attr):
    with pytest.raises(RuntimeError, match=f"{attr} differs"):
        with app_client([stub_ctx("a"), stub_ctx("b", **{attr: DEFAULTS[attr] * 2})], monkeypatch):
            pass


def test_portals_disagreeing_on_the_result_limit_fail_startup(monkeypatch):
    with pytest.raises(RuntimeError, match="mcp_max_result_bytes differs"):
        with app_client([stub_ctx("a"), stub_ctx("b", mcp_max_result_bytes=1024)], monkeypatch):
            pass


def test_a_portal_without_mcp_has_no_say_in_the_mcp_settings(monkeypatch):
    off = stub_ctx("off", mcp_enabled=False, mcp_max_result_bytes="junk", mcp_scan_seconds=-1)

    with app_client([stub_ctx("a"), off], monkeypatch) as c:
        status, _ = rpc(c, "a", "tools/list")

    assert status == 200


def test_no_opt_in_builds_nothing():
    # not even the gate, so a bad MCP setting cannot stop a portal that never asked for MCP
    assert mcp_api.build_mcp_apps([stub_ctx("off", mcp_enabled=False, mcp_concurrency=0)]) == {}


def test_apps_are_dropped_on_shutdown(monkeypatch):
    with app_client([stub_ctx("a")], monkeypatch):
        assert set(server.mcp_dispatcher.apps) == {"a"}

    assert server.mcp_dispatcher.apps == {}


# --- logging -----------------------------------------------------------------

def test_tool_call_is_logged(client, monkeypatch, caplog):
    monkeypatch.setattr(agent_tools, "list_indexes", lambda ctx: {"indexes": []})
    caplog.set_level(logging.INFO)

    _call(client, "list_indexes", {})

    records = _tool_records(caplog)
    assert len(records) == 1
    assert (records[0].tool, records[0].portal, records[0].outcome) == ("list_indexes", "a", "ok")
    assert records[0].levelno == logging.INFO


def test_query_log_carries_index_keys_rows_and_bytes_but_not_where(client, monkeypatch, caplog):
    monkeypatch.setattr(agent_tools, "query_index",
                        lambda ctx, index, keys, **kw: {"rows": [], "returned": 7, "bytes_scanned": 1234})
    caplog.set_level(logging.INFO)

    _call(client, "query", {"index": "gene-finder", "keys": ["T2D"],
                            "where": [{"field": "gene", "op": "=", "value": "SECRETGENE"}]})

    [record] = _tool_records(caplog)
    assert (record.index, record.keys, record.rows, record.bytes_scanned) == ("gene-finder", ["T2D"], 7, 1234)
    assert record.outcome == "ok" and isinstance(record.latency_ms, (int, float))
    assert not hasattr(record, "where")
    assert "SECRETGENE" not in JsonFormatter().format(record)


def test_input_error_is_logged_as_such(client, monkeypatch, caplog):
    def bad(ctx, *a, **k): raise agent_tools.ToolInputError("unknown rsID 'rs0'")
    monkeypatch.setattr(agent_tools, "lookup_rsid", bad)
    caplog.set_level(logging.INFO)

    _call(client, "lookup_rsid", {"rsid": "rs0"})

    [record] = _tool_records(caplog)
    assert record.outcome == "input_error" and record.levelno == logging.INFO


def test_json_log_includes_tool_fields():
    record = logging.LogRecord(name="bioindex.mcp", level=logging.INFO, pathname=__file__,
                               lineno=1, msg="tool", args=(), exc_info=None)
    record.tool = "query"
    record.outcome = "refused"
    record.result_bytes = 70000

    payload = json.loads(JsonFormatter().format(record))

    assert payload["tool"] == "query" and payload["outcome"] == "refused"
    assert payload["result_bytes"] == 70000
