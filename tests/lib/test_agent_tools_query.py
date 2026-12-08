from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import botocore.exceptions
import orjson
import pytest

from bioindex.lib import agent_tools
from bioindex.lib.agent_tools import ToolInputError
from bioindex.lib.index import Index
from bioindex.lib.portal_context import PortalContext
from tests.lib.fake_reader import fail_source, make_reader, r_lines

BUILT = datetime(2026, 1, 1)

# Three sources of three records, so a read that stops partway crosses a source
# boundary. The best two by p, across all of them, are e and b.
SRC = [
    [{"g": "a", "p": 0.5, "n": 1}, {"g": "b", "p": 0.01, "n": 2}, {"g": "c", "p": 0.2, "n": 3}],
    [{"g": "d", "p": 0.05, "n": 4}, {"g": "e", "p": 1e-9, "n": 5}, {"g": "f", "p": 0.9, "n": 6}],
    [{"g": "g", "p": 0.3, "n": 7}, {"g": "h", "p": 0.4, "n": 8}, {"g": "i", "p": 0.7, "n": 9}],
]


@pytest.fixture
def ctx(monkeypatch):
    indexes = {
        ("gene-finder", 1): Index("gene-finder", "GeneFinder", "finder/", "phenotype", BUILT, False),
    }
    config = SimpleNamespace(
        match_limit=3,
        mcp_scan_bytes=10_000_000,
        mcp_scan_seconds=1000.0,
        mcp_max_string=200,
        mcp_max_result_bytes=100_000,
    )
    # no portal database to ask which keywords are restricted
    monkeypatch.setattr(agent_tools, "anonymous_restrictions", lambda c: None)
    return PortalContext(name="p", config=config, engine=MagicMock(), indexes=indexes)


@pytest.fixture
def fetched(ctx, monkeypatch):
    """
    Stand in for query.fetch: every call is recorded, and each reader it hands
    out is kept so a test can look at what became of it.
    """
    held = SimpleNamespace(calls=[], readers=[], sources=SRC)

    def fetch(*args, **kwargs):
        held.calls.append((args, kwargs))
        reader = make_reader(monkeypatch, held.sources)
        held.readers.append(reader)
        return reader

    monkeypatch.setattr(agent_tools.query, "fetch", fetch)
    return held


class _Records:
    """
    A reader's records that note when they are closed. With `then`, they raise
    that after the first record, as bad stored data would.
    """

    def __init__(self, inner, closed, then=None):
        self._inner = inner
        self._closed = closed
        self._then = then
        self._seen = 0

    def __iter__(self):
        return self

    def __next__(self):
        if self._then is not None and self._seen:
            raise self._then

        self._seen += 1
        return next(self._inner)

    def close(self):
        self._closed.append(True)


def _tracked(reader, closed, then=None):
    reader.records = _Records(reader.records, closed, then)


def test_top_n_by_pvalue(ctx, fetched):
    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g", "p"], order_by={"field": "p"}, limit=2)

    assert out["fields"] == ["g", "p"]
    assert out["rows"] == [["e", 1e-9], ["b", 0.01]]
    assert out["complete"]
    assert out["index"] == "gene-finder" and out["keys"] == ["T2D"]


def test_fields_are_passed_through_so_unknown_ones_are_reported(ctx, fetched):
    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g", "pval"], limit=1)

    assert out["rows"] == [["a", None]]
    assert out["unknown_fields"] == ["pval"]


def test_where_filters_before_the_limit_is_applied(ctx, fetched):
    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g"],
                                  where=[{"field": "p", "op": "<", "value": 0.06}], limit=10)

    assert [row[0] for row in out["rows"]] == ["b", "d", "e"]


def test_query_is_fetched_for_the_resolved_index_with_the_keys(ctx, fetched):
    agent_tools.query_index(ctx, "gene-finder", ["T2D"])

    (args, kwargs), = fetched.calls
    assert args == (ctx.config, ctx.engine, ctx.indexes[("gene-finder", 1)], ["T2D"])
    assert kwargs == {"restricted": None}


def test_restrictions_are_passed_to_fetch(ctx, fetched, monkeypatch):
    monkeypatch.setattr(agent_tools, "anonymous_restrictions", lambda c: {"phenotype": {"SECRET"}})

    agent_tools.query_index(ctx, "gene-finder", ["T2D"])

    (_, kwargs), = fetched.calls
    assert kwargs["restricted"] == {"phenotype": {"SECRET"}}


def test_bad_locus_is_an_input_error(ctx, monkeypatch):
    def boom(*a, **k):
        raise ValueError('Failed to parse locus "NOTAGENE" and no such gene')

    monkeypatch.setattr(agent_tools.query, "fetch", boom)

    with pytest.raises(ToolInputError, match='Failed to parse locus "NOTAGENE"'):
        agent_tools.query_index(ctx, "gene-finder", ["NOTAGENE"])


@pytest.mark.parametrize("limit", [0, 501, -1])
def test_limit_bounds(ctx, fetched, limit):
    with pytest.raises(ToolInputError, match="between 1 and 500"):
        agent_tools.query_index(ctx, "gene-finder", ["T2D"], limit=limit)

    assert fetched.calls == []


@pytest.mark.parametrize("limit", [1, 500])
def test_limit_bounds_are_inclusive(ctx, fetched, limit):
    assert agent_tools.query_index(ctx, "gene-finder", ["T2D"], limit=limit)["returned"] == min(limit, 9)


def test_bad_where_is_an_input_error(ctx):
    with pytest.raises(ToolInputError, match=r"where\[0\]"):
        agent_tools.query_index(ctx, "gene-finder", ["T2D"], where=[{"field": "p", "op": "~"}])


def test_bad_input_never_reaches_the_database(ctx, fetched, monkeypatch):
    asked = []
    monkeypatch.setattr(agent_tools, "anonymous_restrictions", lambda c: asked.append(c))

    bad = [
        {"limit": 0},
        {"where": [{"field": "p", "op": "~"}]},
        {"where": "p<1"},
    ]
    for kwargs in bad:
        with pytest.raises(ToolInputError):
            agent_tools.query_index(ctx, "gene-finder", ["T2D"], **kwargs)

    with pytest.raises(ToolInputError, match="unknown index"):
        agent_tools.query_index(ctx, "no-such-index", ["T2D"])

    assert fetched.calls == [] and asked == []


def test_bad_order_by_is_an_input_error(ctx, fetched):
    with pytest.raises(ToolInputError, match="order_by"):
        agent_tools.query_index(ctx, "gene-finder", ["T2D"], order_by={"field": ""})

    # nothing was read to find that out
    assert fetched.readers[0].bytes_read == 0


def test_the_reader_is_closed_after_an_early_limit_stop(ctx, monkeypatch):
    closed = []
    reader = make_reader(monkeypatch, SRC)
    inner = reader.records

    def records():
        try:
            yield from inner
        finally:
            closed.append(True)

    reader.records = records()
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], limit=2)

    assert out["returned"] == 2 and out["complete"]
    # the test still holds the reader, so only an explicit close ran the finally
    assert closed == [True]


def test_the_reader_is_closed_when_select_refuses_the_query(ctx, monkeypatch):
    closed = []
    reader = make_reader(monkeypatch, SRC)
    _tracked(reader, closed)
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    with pytest.raises(ToolInputError):
        agent_tools.query_index(ctx, "gene-finder", ["T2D"], order_by={"field": 1})

    assert closed == [True]


def test_an_error_while_reading_is_not_the_callers_and_closes_the_reader(ctx, monkeypatch):
    # bad stored data (orjson's decode error is a ValueError) is a server fault
    closed = []
    reader = make_reader(monkeypatch, SRC)
    _tracked(reader, closed, then=ValueError("unexpected character in stored record"))
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    with pytest.raises(ValueError, match="unexpected character") as caught:
        agent_tools.query_index(ctx, "gene-finder", ["T2D"], order_by={"field": "p"})

    assert not isinstance(caught.value, ToolInputError)
    assert closed == [True]


def test_a_reader_that_cannot_be_closed_is_still_read(ctx, monkeypatch):
    # a limit on the reader wraps its records in an iterator with no close
    reader = make_reader(monkeypatch, SRC)
    reader.records = iter(list(reader.records))
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    assert agent_tools.query_index(ctx, "gene-finder", ["T2D"], limit=2)["returned"] == 2


def test_a_scan_that_runs_out_of_budget_says_so(ctx, fetched):
    lines = [line for source in r_lines(SRC) for line in source]
    # the budget runs out on the seventh record, in the third of three sources
    ctx.config.mcp_scan_bytes = sum(len(line) for line in lines[:7])

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g", "p"], order_by={"field": "p"}, limit=3)

    assert out["complete"] is False
    assert out["note"].startswith("top ")
    assert "use export for the full result" in out["note"]
    assert out["matched_scanned"] == 7
    assert out["bytes_scanned"] == ctx.config.mcp_scan_bytes
    # the best of what was scanned, which is not the best of all of it
    assert out["rows"] == [["e", 1e-9], ["b", 0.01], ["d", 0.05]]


def test_the_scan_budget_is_the_portals_bytes_and_seconds(ctx, fetched, monkeypatch):
    ctx.config.mcp_scan_bytes = 12345
    ctx.config.mcp_scan_seconds = 7.5
    budgets = []
    select = agent_tools.shape.select

    def spy(reader, **kwargs):
        budgets.append(kwargs["budget"])
        return select(reader, **kwargs)

    monkeypatch.setattr(agent_tools.shape, "select", spy)

    agent_tools.query_index(ctx, "gene-finder", ["T2D"], order_by={"field": "p"})

    [budget] = budgets
    assert (budget.max_bytes, budget.max_seconds) == (12345, 7.5)


def test_long_strings_are_cut_to_the_configured_length(ctx, fetched):
    fetched.sources = [[{"g": "x" * 50, "p": 1}]]
    ctx.config.mcp_max_string = 10

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g"])

    assert out["rows"] == [["x" * 10 + "…[+40 chars]"]]


def test_the_result_is_held_to_the_configured_size(ctx, fetched):
    fetched.sources = [[{"g": f"gene-{i:02}-" + "x" * 40, "p": i} for i in range(20)]]
    ctx.config.mcp_max_result_bytes = 700

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g", "p"])

    assert 0 < out["returned"] < 20
    assert len(orjson.dumps(out)) <= 700
    assert "rows dropped" in out["note"]


# --- data files that could not be read ----------------------------------------

def _denied(lines):
    raise botocore.exceptions.ClientError({"Error": {"Code": "AccessDenied", "Message": "denied"}}, "GetObject")


def _missing(monkeypatch, *bad):
    """
    query.fetch hands out a reader over SRC whose sources at `bad` cannot be read.
    """
    reader = make_reader(monkeypatch, SRC)

    for i in bad:
        fail_source(monkeypatch, reader, i, _denied)

    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)


def test_a_data_file_that_could_not_be_read_makes_the_result_incomplete(ctx, monkeypatch):
    _missing(monkeypatch, 1)

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g"], order_by={"field": "p"})

    # the rest is still served, but it is not the whole answer
    assert [g for (g,) in out["rows"]] == ["b", "c", "g", "h", "a", "i"]
    assert out["complete"] is False
    assert out["note"] == "1 data file(s) could not be read; the result is missing their records"


def test_a_missing_file_counts_even_when_the_limit_is_met(ctx, monkeypatch):
    _missing(monkeypatch, 0)

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g"], limit=2)

    assert out["rows"] == [["d"], ["e"]]
    assert out["complete"] is False
    assert out["note"] == "1 data file(s) could not be read; the result is missing their records"


def test_every_missing_file_is_counted(ctx, monkeypatch):
    _missing(monkeypatch, 0, 2)

    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], fields=["g"], order_by={"field": "p"})

    assert out["rows"] == [["e"], ["d"], ["f"]]
    assert out["note"] == "2 data file(s) could not be read; the result is missing their records"


def test_a_whole_read_is_complete_and_has_no_note(ctx, fetched):
    out = agent_tools.query_index(ctx, "gene-finder", ["T2D"], order_by={"field": "p"})

    assert out["complete"] is True and out["note"] is None
