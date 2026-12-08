import itertools

import pytest

from bioindex.lib.reader import MultiRecordReader
from tests.lib.fake_reader import make_reader, r_lines

SECRET = {"tag": "secret"}
RESTRICT = {"restricted": {"tag": {"secret"}}}


def secrets(n):
    return [{**SECRET, "i": i} for i in range(n)]


def line_bytes(sources, n):
    """
    The bytes of the first n lines across all the sources.
    """
    return sum(len(line) for line in itertools.islice(itertools.chain(*r_lines(sources)), n))


def test_without_a_condition_the_whole_read_happens(monkeypatch):
    sources = [secrets(3) + [{"tag": "open"}], secrets(2)]
    r = make_reader(monkeypatch, sources, **RESTRICT)

    assert list(r.records) == [{"tag": "open"}]
    assert r.restricted_count == 5
    assert r.bytes_read == r.bytes_total
    assert r.at_end


def test_the_condition_is_asked_about_lines_that_yield_nothing(monkeypatch):
    # every line here is dropped as restricted, so no record ever reaches the consumer
    sources = [secrets(100), secrets(100), secrets(100)]
    r = make_reader(monkeypatch, sources, **RESTRICT)
    r.set_stop_condition(lambda: r.bytes_read >= 100)

    assert list(r.records) == []

    # it stopped on the first line that took it past 100 bytes
    assert r.restricted_count == 5
    assert 100 <= r.bytes_read == line_bytes(sources, 5) < r.bytes_total
    assert not r.at_end


def test_the_condition_is_asked_about_lines_the_filter_rejects(monkeypatch):
    sources = [[{"i": i} for i in range(100)] for _ in range(3)]
    r = make_reader(monkeypatch, sources, record_filter=lambda record: record["i"] == 99)
    r.set_stop_condition(lambda: r.filtered_count >= 4)

    assert list(r.records) == []
    assert r.filtered_count == 4
    assert r.bytes_read == line_bytes(sources, 4) < r.bytes_total
    assert not r.at_end


def test_a_record_is_handed_over_before_it_can_stop_the_read(monkeypatch):
    sources = [[{"i": i} for i in range(4)], [{"i": i} for i in range(4, 8)]]
    r = make_reader(monkeypatch, sources)
    r.set_stop_condition(lambda: r.count >= 3)

    assert [record["i"] for record in r.records] == [0, 1, 2]
    assert r.bytes_read == line_bytes(sources, 3)
    assert not r.at_end


def test_the_condition_can_stop_a_read_part_way_through_a_source(monkeypatch):
    sources = [[{"i": i} for i in range(3)], [{"i": i} for i in range(3, 6)]]
    r = make_reader(monkeypatch, sources)
    r.set_stop_condition(lambda: r.count >= 5)

    assert [record["i"] for record in r.records] == [0, 1, 2, 3, 4]
    assert not r.at_end


def test_a_condition_met_on_the_very_last_line_leaves_nothing_unread(monkeypatch):
    sources = [secrets(2), secrets(2)]
    r = make_reader(monkeypatch, sources, **RESTRICT)
    r.set_stop_condition(lambda: r.bytes_read >= r.bytes_total)

    assert list(r.records) == []
    assert r.bytes_read == r.bytes_total
    assert r.at_end


def test_a_condition_can_be_lifted(monkeypatch):
    r = make_reader(monkeypatch, [[{"i": i} for i in range(5)]])
    r.set_stop_condition(lambda: True)
    r.set_stop_condition(None)

    assert len(list(r.records)) == 5
    assert r.at_end


def test_a_stopped_read_is_not_marked_exhausted(monkeypatch):
    # at_end has to mean the data ran out, whatever bytes were counted
    r = make_reader(monkeypatch, [[{"i": i} for i in range(5)], [{"i": 5}]])
    r.set_stop_condition(lambda: r.count >= 2)
    list(r.records)

    assert not r._exhausted
    assert not r.at_end


def test_chained_readers_after_the_stop_open_nothing(monkeypatch):
    first = make_reader(monkeypatch, [[{"i": i} for i in range(4)]])
    second = make_reader(monkeypatch, [[{"i": i} for i in range(4, 8)]])
    multi = MultiRecordReader([first, second])
    multi.set_stop_condition(lambda: multi.bytes_read >= 1)

    assert [record["i"] for record in multi.records] == [0]
    assert second.bytes_read == 0
    assert not multi.at_end
