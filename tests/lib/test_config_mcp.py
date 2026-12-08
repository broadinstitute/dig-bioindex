import pytest
from unittest.mock import patch
from bioindex.lib.config import Config, common_setting

MINIMAL = {
    'BIOINDEX_S3_BUCKET': 'test-bucket',
    'BIOINDEX_RDS_INSTANCE': 'test-instance',
    'BIOINDEX_RDS_USERNAME': 'user',
    'BIOINDEX_RDS_PASSWORD': 'pass',
    'BIOINDEX_BIO_SCHEMA': 'testbio',
    'BIOINDEX_RESPONSE_LIMIT': '512',
    'BIOINDEX_MATCH_LIMIT': '42',
}


def _make(extra=None):
    d = dict(MINIMAL)
    if extra:
        d.update(extra)
    with patch('bioindex.lib.config.describe_rds_instance', return_value={'host': 'h', 'port': 3306, 'name': 'test-instance'}):
        return Config.from_dict(d)


@pytest.mark.parametrize("raw,expected", [("true", True), ("YES", True), ("1", True), (True, True),
                                          ("false", False), ("No", False), ("0", False), (False, False)])
def test_bool_flags_parse(raw, expected):
    assert _make({"BIOINDEX_MCP_ENABLED": raw}).mcp_enabled is expected


def test_bool_flags_tolerate_whitespace_and_case():
    assert _make({"BIOINDEX_MCP_ENABLED": " On "}).mcp_enabled is True
    assert _make({"BIOINDEX_MCP_ENABLED": " off "}).mcp_enabled is False


def test_flags_default_off():
    c = _make()
    assert c.mcp_enabled is False and c.exports_enabled is False


def test_bad_flag_fails_at_startup():
    with pytest.raises(ValueError, match="BIOINDEX_EXPORTS_ENABLED"):
        _make({"BIOINDEX_EXPORTS_ENABLED": "maybe"})


def test_yaml_int_flag_is_rejected():
    # a yaml 2 is an int, not a bool, and must not be coerced to True
    with pytest.raises(ValueError, match="BIOINDEX_MCP_ENABLED"):
        _make({"BIOINDEX_MCP_ENABLED": 2})


def test_mcp_defaults():
    c = _make()
    assert (c.mcp_scan_bytes, c.mcp_scan_seconds, c.mcp_max_string, c.mcp_max_result_bytes,
            c.mcp_concurrency, c.mcp_busy_wait_seconds) == (52428800, 20.0, 500, 65536, 2, 5.0)


def test_common_setting_agrees_or_raises():
    a, b = _make(), _make({"BIOINDEX_MCP_CONCURRENCY": "3"})
    assert common_setting([a, a], "mcp_concurrency") == 2
    with pytest.raises(RuntimeError, match="mcp_concurrency differs"):
        common_setting([a, b], "mcp_concurrency")


def test_common_setting_empty_list_is_none():
    assert common_setting([], "mcp_concurrency") is None
