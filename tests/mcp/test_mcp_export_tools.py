"""
The export and export_status tools: registered only where exports are on, and
their payloads, of any status, are results an agent reads rather than errors.
"""
import json
import logging

import orjson
import pytest

import bioindex.api.mcp as mcp_api
from bioindex.lib import exports
from bioindex.lib.agent_tools import ToolInputError, restrictions_fingerprint

from .helpers import FakeExportService, app_client, export_settings, exporting, publish_export, rpc, stub_ctx

EXPORT_TOOLS = {"export", "export_status"}
EXPORT_ID = "0123456789abcdef01234567"

PAYLOADS = {
    "ready": {"export_id": EXPORT_ID, "status": "ready", "url": "https://example.org/x", "rows": 2,
              "preview": [[1], [2]], "load_hint": "pd.read_json(...)"},
    "pending": {"export_id": EXPORT_ID, "status": "pending"},
    "busy": {"export_id": EXPORT_ID, "status": "busy", "reason": "the export queue is full"},
    "refused": {"export_id": EXPORT_ID, "status": "refused", "refusal": "size", "reason": "too big"},
    "failed": {"export_id": EXPORT_ID, "status": "failed", "reason": "export failed"},
    "unknown": {"export_id": EXPORT_ID, "status": "unknown"},
}


def _call(client, name, arguments, portal="a"):
    status, body = rpc(client, portal, "tools/call", {"name": name, "arguments": arguments})
    assert status == 200, body
    return body["result"]


def _tools(client, portal="a"):
    return {t["name"]: t for t in rpc(client, portal, "tools/list")[1]["result"]["tools"]}


def _exporting(monkeypatch, service, **cfg):
    return exporting([stub_ctx("a", exports_enabled=True, **cfg)], monkeypatch, service)


# --- registration -------------------------------------------------------------

def test_mcp_export_tools_only_when_enabled(monkeypatch):
    service = FakeExportService(PAYLOADS["pending"])
    contexts = [
        stub_ctx("both", exports_enabled=True),
        stub_ctx("mcp_only"),
        stub_ctx("exports_only", mcp_enabled=False, exports_enabled=True),
    ]

    with exporting(contexts, monkeypatch, service) as client:
        assert EXPORT_TOOLS <= set(_tools(client, "both"))
        assert not EXPORT_TOOLS & set(_tools(client, "mcp_only"))


def test_no_export_tools_without_a_service(monkeypatch):
    # exports asked for, but no store configured: the service is None
    with _exporting(monkeypatch, None) as client:
        assert not EXPORT_TOOLS & set(_tools(client))


def test_the_other_tools_are_unchanged_by_exports(monkeypatch):
    with _exporting(monkeypatch, FakeExportService()) as client:
        names = set(_tools(client))

    assert names == {"list_indexes", "describe_index", "match_keys", "count", "query", "lookup_rsid"} | EXPORT_TOOLS


def test_export_input_schema(monkeypatch):
    with _exporting(monkeypatch, FakeExportService()) as client:
        tools = _tools(client)

    export, status = tools["export"]["inputSchema"], tools["export_status"]["inputSchema"]
    assert set(export["properties"]) == {"index", "keys", "fields", "where"}
    assert export["required"] == ["index"]
    assert set(status["properties"]) == {"export_id"} and status["required"] == ["export_id"]


def test_export_descriptions_are_short_and_say_what_to_do_next(monkeypatch):
    with _exporting(monkeypatch, FakeExportService()) as client:
        tools = _tools(client)

    export, status = tools["export"]["description"], tools["export_status"]["description"]

    # every word is in every session's context
    assert len(export) < 500 and len(status) < 150
    for word in ("unshaped", "unlimited", "keys", "gzip JSON-lines", "pending", "export_status", "export_id",
                 "ready", "url", "load_hint", "reason", "busy", "refused", "failed"):
        assert word in export, word


# --- payloads are results ---------------------------------------------------------

@pytest.mark.parametrize("status", PAYLOADS)
def test_mcp_export_returns_payload_not_error(monkeypatch, status):
    payload = PAYLOADS[status]

    with _exporting(monkeypatch, FakeExportService(payload)) as client:
        for result in (_call(client, "export", {"index": "gene-finder"}),
                       _call(client, "export_status", {"export_id": EXPORT_ID})):
            assert result["isError"] is False
            assert json.loads(result["content"][0]["text"]) == payload


@pytest.mark.parametrize("status", PAYLOADS)
def test_an_export_call_logs_its_export_id_and_status(monkeypatch, caplog, status):
    # every export payload is outcome ok; what became of the export is in the payload
    caplog.set_level(logging.INFO)

    with _exporting(monkeypatch, FakeExportService(PAYLOADS[status])) as client:
        _call(client, "export", {"index": "gene-finder"})
        _call(client, "export_status", {"export_id": EXPORT_ID})

    records = [r for r in caplog.records if r.name == "bioindex.mcp"]
    assert [(r.tool, r.outcome, r.export_id, r.result_status) for r in records] == [
        ("export", "ok", EXPORT_ID, status),
        ("export_status", "ok", EXPORT_ID, status),
    ]


def test_other_tools_log_no_export_fields(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(mcp_api.agent_tools, "lookup_rsid", lambda ctx, rsid: {"status": "x", "varId": "1:2:A:G"})

    with _exporting(monkeypatch, FakeExportService()) as client:
        _call(client, "lookup_rsid", {"rsid": "rs1"})

    record, = [r for r in caplog.records if r.name == "bioindex.mcp"]
    assert record.tool == "lookup_rsid"
    assert not hasattr(record, "export_id") and not hasattr(record, "result_status")


def test_the_result_is_compact_json(monkeypatch):
    with _exporting(monkeypatch, FakeExportService(PAYLOADS["pending"])) as client:
        text = _call(client, "export", {"index": "i"})["content"][0]["text"]

    assert text == f'{{"export_id":"{EXPORT_ID}","status":"pending"}}'


def test_export_passes_where_as_plain_dicts_and_the_rest_as_none(monkeypatch):
    service = FakeExportService(PAYLOADS["pending"])
    where = [{"field": "pValue", "op": "<", "value": 5e-8}, {"field": "gene", "op": "not_null"}]

    with _exporting(monkeypatch, service) as client:
        _call(client, "export", {"index": "gene-finder"})
        _call(client, "export", {"index": "gene-finder", "keys": ["T2D"], "fields": ["gene"], "where": where})

    bare, full = service.calls

    assert bare == ("request", "a", "gene-finder", None, None, None)

    # a clause that leaves out its value reaches the service without one
    assert full == ("request", "a", "gene-finder", ["T2D"], ["gene"], where)
    assert all(type(clause) is dict for clause in full[5])


def test_export_status_passes_the_id_and_the_portal(monkeypatch):
    service = FakeExportService(PAYLOADS["unknown"])

    with exporting([stub_ctx("a", exports_enabled=True), stub_ctx("b", exports_enabled=True)],
                   monkeypatch, service) as client:
        _call(client, "export_status", {"export_id": EXPORT_ID}, portal="b")

    assert service.calls == [("status", "b", EXPORT_ID)]


@pytest.mark.parametrize("arguments", [
    {"index": "i", "keys": "T2D"},
    {"index": "i", "where": [{"field": "g", "op": "~"}]},
    {"index": "i", "where": [{"field": "g", "op": "=", "value": 1, "extra": 1}]},
    {"keys": ["T2D"]},
], ids=["keys not a list", "unknown op", "unknown clause key", "no index"])
def test_malformed_export_arguments_are_refused_before_the_service_is_asked(monkeypatch, arguments):
    service = FakeExportService(PAYLOADS["pending"])

    with _exporting(monkeypatch, service) as client:
        assert _call(client, "export", arguments)["isError"] is True

    assert service.calls == []


# --- errors -----------------------------------------------------------------------

def test_a_caller_mistake_is_a_tool_error(monkeypatch):
    service = FakeExportService(error=ToolInputError("unknown index 'x'; call list_indexes"))

    with _exporting(monkeypatch, service) as client:
        result = _call(client, "export", {"index": "x"})

    assert result["isError"] is True
    assert "unknown index 'x'" in result["content"][0]["text"]


def test_export_status_with_a_bad_id_is_a_tool_error(monkeypatch, tmp_path):
    # the real service, so that the refusal is its own and not a fake's
    contexts = [stub_ctx("a", exports_enabled=True, **export_settings(tmp_path))]

    with app_client(contexts, monkeypatch) as client:
        result = _call(client, "export_status", {"export_id": "../../etc/passwd"})
        unknown = _call(client, "export_status", {"export_id": EXPORT_ID})

    assert result["isError"] is True
    assert result["content"][0]["text"].endswith("unknown export id format")

    # an id of the right shape that nothing is known of is a result
    assert unknown["isError"] is False
    assert json.loads(unknown["content"][0]["text"]) == PAYLOADS["unknown"]


def test_export_status_of_an_export_made_before_a_restriction_is_the_failed_payload(monkeypatch, tmp_path):
    # the real service over a real store, so that what is refused is what the
    # store holds and not what a fake was told to say
    contexts = [stub_ctx("a", exports_enabled=True, **export_settings(tmp_path))]
    publish_export(tmp_path, "a", EXPORT_ID, restrictions_fingerprint(None))

    with app_client(contexts, monkeypatch) as client:
        ready = _call(client, "export_status", {"export_id": EXPORT_ID})
        assert json.loads(ready["content"][0]["text"])["status"] == "ready"

        # a keyword is restricted after the file was made
        monkeypatch.setattr(exports, "anonymous_restrictions", lambda ctx: {"g": {"secret"}})
        stale = _call(client, "export_status", {"export_id": EXPORT_ID})

    assert stale["isError"] is False
    assert json.loads(stale["content"][0]["text"]) == {
        "export_id": EXPORT_ID, "status": "failed",
        "reason": "the portal's restrictions changed; request the export again"}


def test_an_unexpected_error_is_masked(monkeypatch):
    with _exporting(monkeypatch, FakeExportService(error=OSError("secret bucket"))) as client:
        result = _call(client, "export", {"index": "i"})

    assert result["isError"] is True
    assert result["content"][0]["text"].endswith(mcp_api.INTERNAL_ERROR)
    assert "secret" not in result["content"][0]["text"]


# --- bounding the payload ----------------------------------------------------------

def _ready(rows, **extra):
    return {"export_id": EXPORT_ID, "status": "ready", "url": "https://example.org/x", "rows": 99,
            "fields": ["gene", "pValue"], "preview": rows, **extra}


def _size(payload):
    return len(orjson.dumps(payload))


def _preview(count):
    return [[f"gene{i:03d}", i * 0.001] for i in range(count)]


def test_a_payload_that_fits_is_unchanged():
    payload = _ready(_preview(5))

    assert mcp_api.fit_preview(payload, _size(payload)) == payload
    assert "preview_note" not in mcp_api.fit_preview(payload, 10 ** 6)


def test_trailing_preview_rows_are_dropped_until_it_fits():
    payload = _ready(_preview(40))
    limit = _size(payload) - 100

    fitted = mcp_api.fit_preview(payload, limit)

    kept = len(fitted["preview"])
    assert 0 < kept < 40
    assert fitted["preview"] == payload["preview"][:kept]
    assert _size(fitted) <= limit
    assert fitted["preview_note"] == f"{40 - kept} preview rows dropped to fit the result limit"

    # as many rows as fit: one more would be over, note included
    one_more = {**fitted, "preview": payload["preview"][:kept + 1],
                "preview_note": f"{40 - kept - 1} preview rows dropped to fit the result limit"}
    assert _size(one_more) > limit


def test_the_notes_own_bytes_are_counted():
    # a limit the dropped-rows payload meets only without its note would let
    # the note push it over; walk every limit to catch an off-by-a-note
    payload = _ready(_preview(25))
    empty = mcp_api.fit_preview(payload, 0)
    floor = _size(empty)

    for limit in range(floor, _size(payload) + 1):
        assert _size(mcp_api.fit_preview(payload, limit)) <= limit, limit


def test_what_fits_never_shrinks_as_the_limit_grows():
    payload = _ready(_preview(25))
    kept = [len(mcp_api.fit_preview(payload, limit)["preview"]) for limit in range(0, _size(payload) + 1)]

    assert kept == sorted(kept)
    assert kept[-1] == 25


def test_even_an_empty_preview_over_the_limit_is_returned_with_the_note():
    payload = _ready(_preview(7))

    fitted = mcp_api.fit_preview(payload, 10)

    assert fitted["preview"] == []
    assert fitted["preview_note"] == "7 preview rows dropped to fit the result limit"
    assert fitted["url"] == payload["url"] and fitted["status"] == "ready"
    assert _size(fitted) > 10


def test_a_payload_with_no_rows_to_drop_is_left_alone():
    # over the limit, but nothing to cut: no note, since no rows were dropped
    for payload in (_ready([]), PAYLOADS["busy"]):
        assert mcp_api.fit_preview(payload, 5) == payload


def test_the_input_payload_is_not_changed():
    payload = _ready(_preview(30))
    before = json.dumps(payload)

    mcp_api.fit_preview(payload, 300)

    assert json.dumps(payload) == before


def test_the_tools_hold_the_payload_to_the_portals_result_limit(monkeypatch):
    payload = _ready(_preview(60))
    limit = _size(payload) // 2

    with _exporting(monkeypatch, FakeExportService(payload), mcp_max_result_bytes=limit) as client:
        for result in (_call(client, "export", {"index": "i"}),
                       _call(client, "export_status", {"export_id": EXPORT_ID})):
            text = result["content"][0]["text"]
            body = json.loads(text)

            assert result["isError"] is False
            assert len(text.encode()) <= limit
            assert body["preview_note"].endswith("preview rows dropped to fit the result limit")
            assert body["preview"] == payload["preview"][:len(body["preview"])]
            assert body["url"] == payload["url"]


def test_exports_have_no_http_route(monkeypatch):
    # exports are for MCP callers only; the tools are the one way in
    with _exporting(monkeypatch, FakeExportService(PAYLOADS["ready"])) as client:
        assert client.post("/a/api/bio/export/gene-finder", json={}).status_code == 404
        assert client.get(f"/a/api/bio/export/{EXPORT_ID}").status_code == 404
        assert EXPORT_TOOLS <= set(_tools(client, "a"))


# --- startup ------------------------------------------------------------------------

def test_startup_rejects_disagreeing_export_settings(monkeypatch, tmp_path):
    contexts = [
        stub_ctx("a", exports_enabled=True, **export_settings(tmp_path, export_store="local")),
        stub_ctx("b", exports_enabled=True, **export_settings(tmp_path, export_store="s3", export_bucket="x")),
    ]

    with pytest.raises(RuntimeError, match="export_store differs"):
        with app_client(contexts, monkeypatch):
            pass


def test_startup_rejects_exports_without_mcp(monkeypatch, tmp_path):
    contexts = [stub_ctx("a", mcp_enabled=False, exports_enabled=True, **export_settings(tmp_path))]

    with pytest.raises(ValueError, match="BIOINDEX_MCP_ENABLED"):
        with app_client(contexts, monkeypatch):
            pass


def test_settings_of_a_portal_that_does_not_export_cannot_stop_startup(monkeypatch, tmp_path):
    contexts = [
        stub_ctx("a", exports_enabled=True, **export_settings(tmp_path)),
        stub_ctx("b", **export_settings(tmp_path, export_store="s3", export_max_bytes=1)),
    ]

    with app_client(contexts, monkeypatch) as client:
        assert EXPORT_TOOLS <= set(_tools(client, "a"))
        assert not EXPORT_TOOLS & set(_tools(client, "b"))


def test_the_service_is_built_before_the_mcp_apps(monkeypatch):
    seen = []
    service = FakeExportService(PAYLOADS["pending"])
    real = mcp_api.build_mcp_apps

    def build_mcp_apps(contexts, export_service=None):
        seen.append(export_service)
        return real(contexts, export_service)

    monkeypatch.setattr("bioindex.server.build_mcp_apps", build_mcp_apps)

    with _exporting(monkeypatch, service):
        pass

    assert seen == [service]
