import contextlib
import json
import logging
import logging.config
import os
import time

import pytest

from bioindex.log_config import ACCESS_FIELDS, LOGGING_CONFIG, JsonFormatter


def _format(exc_info=None, **extra):
    record = logging.LogRecord(
        name="bioindex.access", level=logging.INFO, pathname=__file__,
        lineno=1, msg="request", args=(), exc_info=exc_info,
    )
    for k, v in extra.items():
        setattr(record, k, v)

    return json.loads(JsonFormatter().format(record))


@contextlib.contextmanager
def _host_clock(tz):
    was = os.environ.get("TZ")
    os.environ["TZ"] = tz
    time.tzset()
    try:
        yield
    finally:
        if was is None:
            os.environ.pop("TZ")
        else:
            os.environ["TZ"] = was
        time.tzset()


def test_base_fields_are_always_present():
    out = _format()
    assert out["level"] == "INFO"
    assert out["logger"] == "bioindex.access"
    assert out["msg"] == "request"
    assert out["time"]


def test_time_is_utc_and_says_so_whatever_the_host_clock_is_set_to():
    # a bare local timestamp is not interpretable once it leaves the box
    with _host_clock("America/New_York"):
        assert _format(created=1751000000.0)["time"] == "2025-06-27T04:53:20Z"


def test_access_fields_are_carried_through():
    out = _format(portal="p", status=200, latency_ms=12, client_ip="203.0.113.0",
                  user_agent="curl/8.0", response_bytes=41)
    assert out["portal"] == "p"
    assert out["status"] == 200
    assert out["latency_ms"] == 12
    assert out["client_ip"] == "203.0.113.0"
    assert out["user_agent"] == "curl/8.0"
    assert out["response_bytes"] == 41


def test_export_fields_of_a_tool_call_are_carried_through():
    # result_status, not status: status is the access log's http status
    out = _format(tool="export", outcome="ok", export_id="0123456789abcdef01234567", result_status="pending")
    assert out["export_id"] == "0123456789abcdef01234567"
    assert out["result_status"] == "pending"
    assert "status" not in out


def test_ordinary_log_lines_carry_no_access_fields():
    assert not set(ACCESS_FIELDS) & _format().keys()


def test_a_null_field_is_kept_so_the_access_schema_is_fixed():
    # null means nothing applied, not that the field went unrecorded
    assert _format(portal=None)["portal"] is None


def test_traceback_is_folded_into_the_object():
    try:
        raise RuntimeError("kaboom")
    except RuntimeError:
        import sys
        out = _format(exc_info=sys.exc_info())

    assert "kaboom" in out["exc"]
    # a traceback spans lines; the record must not
    assert "\n" not in json.dumps(out)


def test_config_is_usable_by_dictconfig():
    logging.config.dictConfig(LOGGING_CONFIG)

    assert isinstance(logging.getLogger().handlers[0].formatter, JsonFormatter)
    assert logging.getLogger("uvicorn.access").level == logging.WARNING


def test_mcp_sdk_logs_only_warnings_but_tool_lines_still_get_through(capsys):
    # the SDK says "Terminating session" at INFO on every stateless request;
    # bioindex.mcp is a different tree, so the per-call tool line is untouched
    logging.config.dictConfig(LOGGING_CONFIG)

    assert logging.getLogger("mcp").level == logging.WARNING
    assert not logging.getLogger("mcp.server.streamable_http").isEnabledFor(logging.INFO)
    assert logging.getLogger("bioindex.mcp").isEnabledFor(logging.INFO)

    logging.getLogger("mcp.server.streamable_http").info("Terminating session: None")
    logging.getLogger("mcp.server.mcpserver.server").error("a crash in the SDK itself")
    logging.getLogger("bioindex.mcp").info("tool", extra={"tool": "query", "outcome": "ok"})

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [(line["logger"], line["msg"]) for line in lines] == [
        ("mcp.server.mcpserver.server", "a crash in the SDK itself"),
        ("bioindex.mcp", "tool"),
    ]
    assert lines[1]["tool"] == "query"


@pytest.fixture(autouse=True)
def _restore_logging():
    yield
    logging.config.dictConfig({"version": 1, "disable_existing_loggers": False})
