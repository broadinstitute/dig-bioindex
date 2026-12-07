"""
A source whose object cannot be read (the database out of sync with S3, a
denied or vanished key) is skipped, and a query serves the rest: it logs and
carries on. The reader also keeps the key, so that anything which must be
complete, an export, can tell a short read from a whole one.
"""
import botocore.exceptions
import pytest

from tests.lib.fake_reader import fail_source, make_reader

SRC = [
    [{"g": "a"}, {"g": "b"}],
    [{"g": "c"}, {"g": "d"}],
    [{"g": "e"}, {"g": "f"}],
]


def _denied():
    return botocore.exceptions.ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}}, "GetObject")


def _raises(lines):
    raise _denied()


def _is_gone(lines):
    # what read_lined_object hands back for an object that is not there
    return None


def _raises_partway(lines):
    yield next(lines)
    raise _denied()


def _genes(reader):
    return [record["g"] for record in reader.records]


def test_a_whole_read_misses_nothing(monkeypatch):
    reader = make_reader(monkeypatch, SRC)

    assert _genes(reader) == list("abcdef")
    assert reader.missing_sources == []


@pytest.mark.parametrize("failure, served", [
    (_raises, list("abef")),
    (_is_gone, list("abef")),
    # a source that fails after giving up a record keeps that record, as before
    (_raises_partway, list("abcef")),
])
def test_an_unreadable_source_is_skipped_and_recorded(monkeypatch, caplog, failure, served):
    reader = make_reader(monkeypatch, SRC)
    bad = fail_source(monkeypatch, reader, 1, failure)

    with caplog.at_level("ERROR"):
        assert _genes(reader) == served

    assert reader.missing_sources == [bad]
    assert f"Failed to read key {bad}; some records missing" in caplog.text


def test_every_unreadable_source_is_recorded_in_order(monkeypatch):
    reader = make_reader(monkeypatch, SRC)
    first = fail_source(monkeypatch, reader, 0, _raises)
    last = fail_source(monkeypatch, reader, 2, _is_gone)

    assert _genes(reader) == ["c", "d"]
    assert reader.missing_sources == [first, last]
