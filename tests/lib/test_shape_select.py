import pytest

from bioindex.lib.shape import select, Budget, ShapeError
from tests.lib.fake_reader import make_reader, r_lines

SRC = [[{"g": "a", "p": 0.5}, {"g": "b", "p": 0.01}],
       [{"g": "c", "p": 0.2}, {"g": "d"}],
       [{"g": "e", "p": 1e-9}, {"g": "f", "p": "NA"}]]
BIG = Budget(max_bytes=10**9, max_seconds=60)


def genes(selection):
    return [x["g"] for x in selection.rows]


def test_first_n_without_where_stops_early(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    s = select(r, limit=3, budget=BIG)
    assert [x["g"] for x in s.rows] == ["a", "b", "c"]
    assert s.complete and s.stop_reason == "limit" and not s.ordered


def test_first_n_stops_reading_at_the_limit(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    s = select(r, limit=3, budget=BIG)

    # it read through the third record and not a byte further
    assert s.bytes_scanned == r.bytes_read == sum(len(line) for line in sum(r_lines(SRC), [])[:3])
    assert s.bytes_scanned < s.bytes_total
    assert s.matched_scanned == 3


def test_top_n_spans_all_sources(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), order_by={"field": "p"}, limit=2, budget=BIG)
    assert [x["g"] for x in s.rows] == ["e", "b"]
    assert s.complete and s.stop_reason is None and s.matched_scanned == 6
    assert s.ordered
    assert s.bytes_scanned == s.bytes_total


def test_order_by_mixed_types_never_raises(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), order_by={"field": "p", "desc": True}, limit=6, budget=BIG)
    assert [x["g"] for x in s.rows] == ["a", "c", "b", "e", "f", "d"]   # numbers desc, then "NA", then missing


def test_missing_and_non_numeric_values_come_last_ascending_too(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), order_by={"field": "p"}, limit=6, budget=BIG)
    assert genes(s) == ["e", "b", "c", "a", "f", "d"]


def test_strings_sort_lexicographically_in_both_directions(monkeypatch):
    sources = [[{"g": "ab"}, {"g": "b"}], [{"g": "a"}, {"g": "abc"}, {"g": None}, {"g": True}]]

    asc = select(make_reader(monkeypatch, sources), order_by={"field": "g"}, limit=6, budget=BIG)
    assert [x["g"] for x in asc.rows[:4]] == ["a", "ab", "abc", "b"]

    desc = select(make_reader(monkeypatch, sources), order_by={"field": "g", "desc": True}, limit=6, budget=BIG)
    assert [x["g"] for x in desc.rows[:4]] == ["b", "abc", "ab", "a"]

    # null and boolean are neither numbers nor strings, so they trail in reader order
    for s in (asc, desc):
        assert [x["g"] for x in s.rows[4:]] == [None, True]


def test_numbers_sort_before_strings_whichever_way(monkeypatch):
    sources = [[{"v": "x"}, {"v": 7}], [{"v": "a"}, {"v": -3}]]
    for desc, expected in ((False, [-3, 7, "a", "x"]), (True, [7, -3, "x", "a"])):
        s = select(make_reader(monkeypatch, sources), order_by={"field": "v", "desc": desc}, limit=4, budget=BIG)
        assert [x["v"] for x in s.rows] == expected


@pytest.mark.parametrize("desc", [False, True])
def test_ties_keep_reader_order(monkeypatch, desc):
    sources = [[{"i": 0, "p": 1}, {"i": 1, "p": 2}, {"i": 2, "p": 1}],
               [{"i": 3, "p": 2}, {"i": 4, "p": 1}, {"i": 5}, {"i": 6}]]

    s = select(make_reader(monkeypatch, sources), order_by={"field": "p", "desc": desc}, limit=7, budget=BIG)
    expected = [1, 3, 0, 2, 4, 5, 6] if desc else [0, 2, 4, 1, 3, 5, 6]
    assert [x["i"] for x in s.rows] == expected

    # a smaller limit evicts the later of two equal records, never the earlier
    s = select(make_reader(monkeypatch, sources), order_by={"field": "p", "desc": desc}, limit=3, budget=BIG)
    assert [x["i"] for x in s.rows] == expected[:3]


def test_where_then_limit(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), where=[{"field": "p", "op": "<", "value": 0.3}], limit=10, budget=BIG)
    assert [x["g"] for x in s.rows] == ["b", "c", "e"]


def test_where_reads_everything_and_counts_what_matched(monkeypatch):
    # a where without order_by still can't stop at the limit: matched_scanned
    # is the agent's count of how much more there was
    s = select(make_reader(monkeypatch, SRC), where=[{"field": "p", "op": "<", "value": 0.3}], limit=1, budget=BIG)
    assert genes(s) == ["b"]
    assert s.matched_scanned == 3
    assert s.complete and s.stop_reason is None and not s.ordered
    assert s.bytes_scanned == s.bytes_total


def test_where_and_order_by_together(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), where=[{"field": "p", "op": "<", "value": 0.3}],
               order_by={"field": "p", "desc": True}, limit=2, budget=BIG)
    assert genes(s) == ["c", "b"]
    assert s.matched_scanned == 3


def test_an_empty_where_is_no_where(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), where=[], limit=2, budget=BIG)
    assert genes(s) == ["a", "b"] and s.stop_reason == "limit"


def test_nothing_matching_is_still_complete(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), where=[{"field": "g", "op": "=", "value": "zzz"}], limit=5, budget=BIG)
    assert s.rows == [] and s.matched_scanned == 0 and s.complete and s.stop_reason is None


def test_fewer_records_than_the_limit_is_complete(monkeypatch):
    s = select(make_reader(monkeypatch, SRC), limit=50, budget=BIG)
    assert len(s.rows) == 6 and s.complete and s.stop_reason is None


def test_byte_budget_cuts_mid_source(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    first_source_bytes = sum(len(line) for line in r_lines(SRC)[0])
    s = select(r, order_by={"field": "p"}, limit=5, budget=Budget(max_bytes=first_source_bytes + 1, max_seconds=60))
    assert not s.complete and s.stop_reason == "bytes"
    assert 0 < s.bytes_scanned < s.bytes_total

    # it stopped on the first record past the budget, so the later sources were never read
    assert genes(s) == ["b", "c", "a"]
    assert s.matched_scanned == 3


def test_byte_budget_applies_when_stopping_early_too(monkeypatch):
    # a limit that is never reached must not let an unfiltered read run on forever
    r = make_reader(monkeypatch, SRC)
    first_source_bytes = sum(len(line) for line in r_lines(SRC)[0])
    s = select(r, limit=5, budget=Budget(max_bytes=first_source_bytes, max_seconds=60))
    assert not s.complete and s.stop_reason == "bytes"
    assert genes(s) == ["a", "b"]


def test_the_limit_wins_when_it_and_a_budget_arrive_together(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    two_records = sum(len(line) for line in r_lines(SRC)[0])
    s = select(r, limit=2, budget=Budget(max_bytes=two_records, max_seconds=60))
    assert s.complete and s.stop_reason == "limit"


def test_a_budget_that_runs_out_with_the_data_is_complete(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    everything = sum(len(line) for source in r_lines(SRC) for line in source)
    s = select(r, order_by={"field": "p"}, limit=3, budget=Budget(max_bytes=everything, max_seconds=60))

    # tripped on the final record, but there was nothing left to miss
    assert s.complete and s.stop_reason is None
    assert genes(s) == ["e", "b", "c"]
    assert s.bytes_scanned == s.bytes_total


def test_time_budget(monkeypatch):
    ticks = iter(range(100))
    s = select(make_reader(monkeypatch, SRC), where=[{"field": "g", "op": "not_null"}], limit=10,
               budget=Budget(max_bytes=10**9, max_seconds=2, clock=lambda: next(ticks)))
    assert not s.complete and s.stop_reason == "seconds"
    assert s.matched_scanned == 2 and genes(s) == ["a", "b"]


def test_the_clock_starts_when_select_does(monkeypatch):
    # elapsed time is measured from the first reading of the clock, not from zero
    ticks = iter(range(1000, 1100))
    s = select(make_reader(monkeypatch, SRC), where=[{"field": "g", "op": "not_null"}], limit=10,
               budget=Budget(max_bytes=10**9, max_seconds=10, clock=lambda: next(ticks)))
    assert s.complete and len(s.rows) == 6


def test_multibyte_records_count_their_bytes(monkeypatch):
    sources = [[{"g": "é" * 10}], [{"g": "x"}]]
    r = make_reader(monkeypatch, sources)
    first = len(r_lines(sources)[0][0])
    s = select(r, order_by={"field": "g"}, limit=5, budget=Budget(max_bytes=first, max_seconds=60))
    assert s.stop_reason == "bytes" and s.bytes_scanned == first


@pytest.mark.parametrize("order_by", [
    "p",
    ["p"],
    {},
    {"field": ""},
    {"field": 3},
    {"field": "p", "desc": "yes"},
    {"field": "p", "desc": 1},
])
def test_a_malformed_order_by_is_rejected_before_reading(monkeypatch, order_by):
    r = make_reader(monkeypatch, SRC)
    with pytest.raises(ShapeError, match="^order_by: "):
        select(r, order_by=order_by, limit=3, budget=BIG)
    assert r.bytes_read == 0


def test_a_malformed_where_is_rejected_before_reading(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    with pytest.raises(ShapeError, match="^where"):
        select(r, where=[{"field": "p", "op": "~"}], limit=3, budget=BIG)
    assert r.bytes_read == 0


# Lines the reader drops (restricted, or rejected by its own filter) never reach
# select's loop, so the budget has to reach into the reader to stop a scan of them.
SECRET = {"tag": "secret"}
OPEN = {"tag": "open"}
MOSTLY_DROPPED = [[{**SECRET, "i": i} for i in range(100)],
                  [{**SECRET, "i": i} for i in range(100)],
                  [{**SECRET, "i": i} for i in range(100)] + [OPEN]]

DROPPED_BY = [
    pytest.param({"restricted": {"tag": {"secret"}}}, id="restricted"),
    pytest.param({"record_filter": lambda record: record["tag"] == "open"}, id="filtered"),
]


@pytest.mark.parametrize("reader_args", DROPPED_BY)
def test_the_byte_budget_stops_a_scan_of_dropped_lines(monkeypatch, reader_args):
    r = make_reader(monkeypatch, MOSTLY_DROPPED, **reader_args)
    s = select(r, limit=1, budget=Budget(max_bytes=100, max_seconds=60))

    assert not s.complete and s.stop_reason == "bytes"
    assert s.rows == []
    assert 100 <= s.bytes_scanned < s.bytes_total

    # it overshot by no more than the one line that crossed the budget
    assert s.bytes_scanned < 100 + max(len(line) for line in r_lines(MOSTLY_DROPPED)[0])


@pytest.mark.parametrize("reader_args", DROPPED_BY)
def test_the_time_budget_stops_a_scan_of_dropped_lines(monkeypatch, reader_args):
    ticks = iter(range(10**6))
    r = make_reader(monkeypatch, MOSTLY_DROPPED, **reader_args)
    s = select(r, limit=1, budget=Budget(max_bytes=10**9, max_seconds=5, clock=lambda: next(ticks)))

    assert not s.complete and s.stop_reason == "seconds"
    assert s.rows == []

    # the clock was read once per line consumed, so five lines took five ticks
    assert s.bytes_scanned == sum(len(line) for line in r_lines(MOSTLY_DROPPED)[0][:5])
    assert s.bytes_scanned < s.bytes_total


@pytest.mark.parametrize("reader_args", DROPPED_BY)
def test_dropped_lines_within_budget_are_scanned_to_the_open_record(monkeypatch, reader_args):
    s = select(make_reader(monkeypatch, MOSTLY_DROPPED, **reader_args), limit=1, budget=BIG)

    assert s.rows == [OPEN] and s.complete and s.stop_reason == "limit"
    assert s.bytes_scanned == s.bytes_total


def test_a_budget_met_on_the_last_dropped_line_is_complete(monkeypatch):
    # nothing was left unread, so there is nothing to tell the agent it missed
    sources = [[{**SECRET, "i": i} for i in range(3)], [{**SECRET, "i": i} for i in range(3)]]
    total = sum(len(line) for source in r_lines(sources) for line in source)

    s = select(make_reader(monkeypatch, sources, restricted={"tag": {"secret"}}), limit=5,
               order_by={"field": "i"}, budget=Budget(max_bytes=total, max_seconds=60))

    assert s.complete and s.stop_reason is None and s.rows == []


def test_a_select_does_not_leave_its_budget_on_the_reader(monkeypatch):
    r = make_reader(monkeypatch, SRC)
    select(r, limit=1, budget=Budget(max_bytes=1, max_seconds=60))

    # carrying on with the reader afterwards is not cut short by a spent budget
    assert len(list(r.records)) == 5
