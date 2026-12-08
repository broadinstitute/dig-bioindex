from types import SimpleNamespace

import pytest

from bioindex.lib import query
from tests.lib.fake_reader import make_reader


def test_estimate_count_is_exact_when_the_sample_reaches_the_end(monkeypatch):
    reader = make_reader(monkeypatch, [[{"i": i} for i in range(30)], [{"i": i} for i in range(20)]])

    assert query.estimate_count(reader) == 50


def test_estimate_count_extrapolates_from_the_bytes_read(monkeypatch):
    reader = make_reader(monkeypatch, [[{"i": i} for i in range(1000)]])

    estimate = query.estimate_count(reader)

    # 500 records were sampled; every line is about the same size
    assert reader.bytes_read < reader.bytes_total
    assert 950 <= estimate <= 1050


def test_estimate_count_samples_no_more_than_500_records():
    read = []

    def records():
        for i in range(10_000):
            read.append(i)
            yield {"i": i}

    reader = SimpleNamespace(records=records(), at_end=False, count=0, bytes_read=500, bytes_total=10_000)

    assert query.estimate_count(reader) == 500 * 10_000 // 500
    assert len(read) == 500


@pytest.mark.parametrize("q,builds_with", [(["T2D"], "_run_query"), ([], "fetch_all")])
def test_count_builds_its_reader_and_hands_it_to_estimate_count(monkeypatch, q, builds_with):
    reader = make_reader(monkeypatch, [[{"i": i} for i in range(4)]])
    built = []
    monkeypatch.setattr(query, "_run_query", lambda *a: built.append("_run_query") or reader)
    monkeypatch.setattr(query, "fetch_all", lambda *a: built.append("fetch_all") or reader)

    assert query.count("config", "engine", "index", q) == 4
    assert built == [builds_with]
