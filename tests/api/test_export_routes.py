"""
The export routes: what the export service says, as the HTTP status a client
can act on, over the real app and its lifespan.
"""
import asyncio
import inspect

import pytest

import bioindex.api.export as export_api
import bioindex.server as server
from bioindex.lib import exports
from bioindex.lib.agent_tools import ToolInputError, restrictions_fingerprint

from ..mcp.helpers import FakeExportService, app_client, export_settings, exporting, publish_export, stub_ctx

EXPORT_ID = "0123456789abcdef01234567"
NOT_ENABLED = {"detail": "exports are not enabled for this portal"}


def _payload(status, **extra):
    return {"export_id": EXPORT_ID, "status": status, **extra}


READY = _payload("ready", url="https://example.org/x", url_expires_at="2026-12-07T12:00:00Z", format="jsonl.gz",
                 rows=2, bytes=10, fields=["a"], preview=[[1], [2]], load_hint="pd.read_json(...)")
PENDING = _payload("pending")
BUSY = _payload("busy", reason="the export queue is full; try again in a few minutes")
FAILED = _payload("failed", reason="export failed")
UNKNOWN = _payload("unknown")
TOO_BIG = _payload("refused", refusal="size", reason="export would read about 30.0 GiB; the limit is 20 GiB.")
OVER_BUDGET = _payload("refused", refusal="daily_budget", reason="daily export budget reached; try again tomorrow (UTC)")

STATUS_CODES = [
    (READY, 200),
    (PENDING, 202),
    (BUSY, 503),
    (FAILED, 502),
    (UNKNOWN, 404),
    (TOO_BIG, 413),
    (OVER_BUDGET, 429),
]


@pytest.fixture
def serve(monkeypatch):
    """
    Serve one exports-enabled portal, "a", behind `service`; the client is
    live until the end of the test.
    """
    stack = []

    def start(service, **cfg):
        context = exporting([stub_ctx("a", mcp_enabled=False, exports_enabled=True, **cfg)], monkeypatch, service)
        stack.append(context)
        return context.__enter__()

    yield start

    for context in reversed(stack):
        context.__exit__(None, None, None)


def _post(client, body=None, index="gene-finder", **kwargs):
    return client.post(f"/a/api/bio/export/{index}", json=body, **kwargs)


def _get(client, export_id=EXPORT_ID):
    return client.get(f"/a/api/bio/export/{export_id}")


# --- status codes -------------------------------------------------------------

@pytest.mark.parametrize("payload, code", STATUS_CODES, ids=lambda p: p if isinstance(p, int) else p["status"])
def test_post_then_get_status_codes(serve, payload, code):
    client = serve(FakeExportService(payload))

    for response in (_post(client, {"keys": ["T2D"]}), _get(client)):
        assert response.status_code == code
        assert response.json() == payload


def test_retry_after_comes_with_busy_and_nothing_else(serve):
    service = FakeExportService(BUSY)
    client = serve(service)

    assert _post(client).headers["Retry-After"] == "30"
    assert _get(client).headers["Retry-After"] == "30"

    for payload in (READY, PENDING, FAILED, UNKNOWN, TOO_BIG, OVER_BUDGET):
        service.payload = payload
        assert "Retry-After" not in _post(client).headers


def test_a_refusal_is_mapped_on_its_field_not_its_reason(serve):
    # the reasons are prose for a person; reading them for a code would break
    # the day one is reworded
    size_that_says_budget = _payload("refused", refusal="size", reason="the daily budget is not the problem")
    budget_that_says_size = _payload("refused", refusal="daily_budget", reason="export would read 30 GiB; size limit")
    service = FakeExportService(size_that_says_budget)
    client = serve(service)

    assert _post(client).status_code == 413

    service.payload = budget_that_says_size
    assert _post(client).status_code == 429


# --- no-store ------------------------------------------------------------------

@pytest.mark.parametrize("payload, _", STATUS_CODES, ids=lambda p: p if isinstance(p, int) else p["status"])
def test_every_payload_is_no_store(serve, payload, _):
    # a ready export carries a signed url that expires, and a pending one is
    # ready a minute later: neither may sit in a cache
    client = serve(FakeExportService(payload))

    assert _post(client).headers["Cache-Control"] == "no-store"
    assert _get(client).headers["Cache-Control"] == "no-store"


def test_a_bad_request_is_no_store(serve):
    client = serve(FakeExportService(error=ToolInputError("nope")))

    assert _post(client).headers["Cache-Control"] == "no-store"
    assert _get(client).headers["Cache-Control"] == "no-store"


def test_a_portal_without_exports_is_no_store(monkeypatch):
    with exporting([stub_ctx("a", mcp_enabled=False)], monkeypatch, None) as client:
        assert _post(client).headers["Cache-Control"] == "no-store"
        assert _get(client).headers["Cache-Control"] == "no-store"


# --- not enabled ---------------------------------------------------------------

def test_export_routes_404_when_not_enabled(monkeypatch):
    # a service exists for the portals that export; "b" is not one of them
    service = FakeExportService(READY)
    contexts = [stub_ctx("a", mcp_enabled=False, exports_enabled=True), stub_ctx("b", mcp_enabled=False)]

    with exporting(contexts, monkeypatch, service) as client:
        assert client.post("/b/api/bio/export/gene-finder", json={}).status_code == 404
        assert client.post("/b/api/bio/export/gene-finder", json={}).json() == NOT_ENABLED

        response = client.get(f"/b/api/bio/export/{EXPORT_ID}")
        assert (response.status_code, response.json()) == (404, NOT_ENABLED)

        assert client.get(f"/a/api/bio/export/{EXPORT_ID}").status_code == 200

    assert service.calls == [("status", "a", EXPORT_ID)]


def test_export_routes_404_when_there_is_no_service(monkeypatch):
    # every portal asked for exports, but nothing was configured to hold them
    with exporting([stub_ctx("a", mcp_enabled=False, exports_enabled=True)], monkeypatch, None) as client:
        response = _post(client)
        assert (response.status_code, response.json()) == (404, NOT_ENABLED)

        response = _get(client)
        assert (response.status_code, response.json()) == (404, NOT_ENABLED)


# --- what the service is asked --------------------------------------------------

def test_the_body_reaches_the_service_as_plain_values(serve):
    service = FakeExportService(PENDING)
    client = serve(service)

    where = [{"field": "pValue", "op": "<", "value": 5e-8}, {"field": "gene", "op": "not_null"}]
    _post(client, {"keys": ["T2D"], "fields": ["gene"], "where": where})

    # a clause without its value arrives without one, so the service refuses
    # "<" with no value rather than compare with null
    assert service.calls == [("request", "a", "gene-finder", ["T2D"], ["gene"], where)]
    assert all(type(clause) is dict for clause in service.calls[0][5])


@pytest.mark.parametrize("body", [{}, None], ids=["empty object", "no body"])
def test_an_empty_request_is_the_whole_index(serve, body):
    service = FakeExportService(PENDING)
    client = serve(service)

    assert _post(client, body).status_code == 202
    assert service.calls == [("request", "a", "gene-finder", None, None, None)]


def test_the_status_route_passes_the_id_and_the_portal(serve):
    service = FakeExportService(UNKNOWN)
    client = serve(service)

    _get(client)

    assert service.calls == [("status", "a", EXPORT_ID)]


def test_each_portal_is_asked_about_its_own_exports(monkeypatch):
    service = FakeExportService(PENDING)
    contexts = [stub_ctx(name, mcp_enabled=False, exports_enabled=True) for name in ("a", "b")]

    with exporting(contexts, monkeypatch, service) as client:
        client.post("/b/api/bio/export/i", json={})
        client.post("/a/api/bio/export/i", json={})

    assert [call[1] for call in service.calls] == ["b", "a"]


# --- caller mistakes -------------------------------------------------------------

def test_bad_where_is_400(serve):
    service = FakeExportService(error=ToolInputError("where[0]: unknown op '~'"))
    client = serve(service)

    response = _post(client, {"where": [{"field": "gene", "op": "="}]})

    assert response.status_code == 400
    assert response.json() == {"detail": "where[0]: unknown op '~'"}


def test_a_bad_id_is_400(serve):
    client = serve(FakeExportService(error=ToolInputError("unknown export id format")))

    response = _get(client, "not-an-id")

    assert (response.status_code, response.json()) == (400, {"detail": "unknown export id format"})


@pytest.mark.parametrize("body", [
    {"keys": "T2D"},
    {"keys": [1]},
    {"fields": "gene"},
    {"where": [{"field": "gene", "op": "~", "value": 1}]},
    {"where": [{"field": "gene", "op": "=", "value": 1, "extra": True}]},
    {"limit": 5},
], ids=["keys not a list", "key not a string", "fields not a list", "unknown op", "unknown clause key",
        "unknown body field"])
def test_a_malformed_body_is_422_before_the_service_is_asked(serve, body):
    service = FakeExportService(READY)
    client = serve(service)

    assert _post(client, body).status_code == 422
    assert service.calls == []


# --- failures ---------------------------------------------------------------------

def test_a_store_failure_is_a_500_with_a_request_id(serve):
    # the portal middleware owns the 500; the route does not swallow the error
    client = serve(FakeExportService(error=OSError("the bucket is gone")))

    response = _post(client)

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal server error"
    assert response.json()["request_id"]
    assert "bucket" not in response.text


# --- the handlers run off the event loop -------------------------------------------

def test_the_service_is_called_off_the_event_loop(serve):
    # its S3 and Batch calls block; a sync handler is run in FastAPI's thread
    # pool, where there is no running loop
    seen = []

    class Watching(FakeExportService):
        def _answer(self):
            try:
                asyncio.get_running_loop()
                seen.append("event loop")
            except RuntimeError:
                seen.append("worker thread")
            return PENDING

    client = serve(Watching())
    _post(client)
    _get(client)

    assert seen == ["worker thread", "worker thread"]


def test_the_handlers_are_plain_functions():
    assert not inspect.iscoroutinefunction(export_api.api_export)
    assert not inspect.iscoroutinefunction(export_api.api_export_status)


# --- wiring -----------------------------------------------------------------------

def test_the_lifespan_stores_the_service_and_clears_it(monkeypatch):
    service = FakeExportService(READY)

    with exporting([stub_ctx("a", mcp_enabled=False, exports_enabled=True)], monkeypatch, service):
        assert server.app.state.export_service is service

    assert server.app.state.export_service is None


def test_a_service_does_not_outlive_its_app(monkeypatch):
    # the module-level app is reused by every test: a lifespan that failed
    # after building the service must not leave it for the next app
    service = FakeExportService(READY)

    with pytest.raises(RuntimeError, match="BIOINDEX_MCP_CONCURRENCY must be a positive number"):
        with exporting([stub_ctx("a", exports_enabled=True, mcp_concurrency=0)], monkeypatch, service):
            pass

    assert server.app.state.export_service is None


def test_the_real_service_is_built_from_the_portals_settings(monkeypatch, tmp_path):
    contexts = [stub_ctx("a", mcp_enabled=False, exports_enabled=True, **export_settings(tmp_path))]

    with app_client(contexts, monkeypatch) as client:
        assert type(server.app.state.export_service).__name__ == "ExportService"

        # nothing was exported, so nothing is known of this id
        unknown = _get(client)
        assert (unknown.status_code, unknown.json()) == (404, _payload("unknown"))

        # and an id that could not have been made is refused, not looked up
        assert _get(client, "not-an-id").status_code == 400


def test_an_export_made_before_a_restriction_is_a_502_with_its_reason(monkeypatch, tmp_path):
    # the real service over a real store, so that what is refused is what the
    # store holds and not what a fake was told to say
    contexts = [stub_ctx("a", mcp_enabled=False, exports_enabled=True, **export_settings(tmp_path))]
    publish_export(tmp_path, "a", EXPORT_ID, restrictions_fingerprint(None))

    with app_client(contexts, monkeypatch) as client:
        ready = _get(client)
        assert (ready.status_code, ready.json()["status"]) == (200, "ready")
        assert ready.json()["url"] and ready.json()["preview"]

        # a keyword is restricted after the file was made
        monkeypatch.setattr(exports, "anonymous_restrictions", lambda ctx: {"g": {"secret"}})
        stale = _get(client)

    assert stale.status_code == 502
    assert stale.json() == _payload("failed", reason="the portal's restrictions changed; request the export again")
    assert stale.headers["Cache-Control"] == "no-store"


def test_no_portal_exporting_means_no_service(monkeypatch):
    with app_client([stub_ctx("a", mcp_enabled=False)], monkeypatch) as client:
        assert server.app.state.export_service is None
        assert _get(client).status_code == 404
