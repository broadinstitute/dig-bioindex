import ast
import hashlib
import inspect
import os
import pathlib
import subprocess
import sys
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from bioindex.lib import agent_tools
from bioindex.lib.agent_tools import ToolInputError
from bioindex.lib.index import ZERO_DATETIME, Index
from bioindex.lib.portal_context import PortalContext
from tests.lib.fake_reader import make_reader

BUILT = datetime(2026, 1, 1)


def _indexes():
    return {
        ("gene-finder", 1): Index("gene-finder", "GeneFinder", "finder/", "phenotype", BUILT, False),
        ("gene-finder", 2): Index("gene-finder", "GeneFinder2", "finder2/", "phenotype,ancestry", BUILT, False),
        # a zero date is truthy, so this is only unbuilt to code that asks is_built
        ("pending-index", 1): Index("pending-index", "Pending", "pending/", "gene", ZERO_DATETIME, False),
        ("mixed", 1): Index("mixed", "Mixed", "mixed/", "gene", BUILT, False),
        ("mixed", 2): Index("mixed", "Mixed2", "mixed2/", "gene,tissue", None, False),
        ("variant-regions", 2): Index(
            "variant-regions", "VarRegions", "vr/", "phenotype,chromosome:start-stop;locus_step=250", BUILT, False),
    }


@pytest.fixture
def db(monkeypatch):
    """
    The indexes the fake database holds, and the number of times it was read.
    """
    held = SimpleNamespace(indexes=_indexes(), reads=0)

    def list_indexes(engine, filter_built=False):
        held.reads += 1
        return list(held.indexes.values())

    monkeypatch.setattr(agent_tools.index.Index, "list_indexes", list_indexes)
    return held


@pytest.fixture
def ctx(db):
    config = SimpleNamespace(match_limit=3, variant_dynamodb_table="t")
    return PortalContext(name="p", config=config, engine=MagicMock(), indexes=dict(db.indexes))


# --- list_indexes ----------------------------------------------------------

def test_list_indexes_groups_arities(ctx):
    out = agent_tools.list_indexes(ctx)
    assert out["indexes"][0] == {"index": "gene-finder", "keys": [["phenotype"], ["phenotype", "ancestry"]],
                                 "locus": False, "built": True}


def test_list_indexes_is_sorted_by_name_and_reports_locus_and_built(ctx):
    out = {i["index"]: i for i in agent_tools.list_indexes(ctx)["indexes"]}

    assert list(out) == ["gene-finder", "mixed", "pending-index", "variant-regions"]
    assert out["pending-index"]["built"] is False
    # built only when every arity of the name is
    assert out["mixed"]["built"] is False
    assert out["mixed"]["keys"] == [["gene"], ["gene", "tissue"]]
    # the locus column as the schema spells it, without the bucket-size modifier
    assert out["variant-regions"] == {"index": "variant-regions", "keys": [["phenotype", "chromosome:start-stop"]],
                                      "locus": True, "built": True}


def test_list_indexes_orders_arities_ascending_whatever_the_dict_order(ctx):
    ctx.indexes = dict(reversed(list(ctx.indexes.items())))
    out = {i["index"]: i for i in agent_tools.list_indexes(ctx)["indexes"]}
    assert out["gene-finder"]["keys"] == [["phenotype"], ["phenotype", "ancestry"]]


def test_list_indexes_reads_the_context_without_touching_the_database(ctx, db):
    agent_tools.list_indexes(ctx)
    assert db.reads == 0
    ctx.engine.connect.assert_not_called()


# --- resolve_index ---------------------------------------------------------

def test_resolve_index_returns_the_index_for_that_arity(ctx):
    assert agent_tools.resolve_index(ctx, "gene-finder", 2) is ctx.indexes[("gene-finder", 2)]


def test_a_hit_does_not_refresh(ctx, db):
    agent_tools.resolve_index(ctx, "gene-finder", 1)
    assert db.reads == 0


def test_wrong_arity_lists_choices(ctx):
    with pytest.raises(ToolInputError, match=r"takes 1 or 2 keys \(phenotype or phenotype,ancestry\); got 3"):
        agent_tools.resolve_index(ctx, "gene-finder", 3)


def test_wrong_arity_on_a_single_arity_index(ctx):
    with pytest.raises(ToolInputError, match=r"index 'variant-regions' takes 2 keys \(phenotype,chromosome:start-stop\); got 1"):
        agent_tools.resolve_index(ctx, "variant-regions", 1)


def test_wrong_arity_lists_unbuilt_arities_too(ctx):
    with pytest.raises(ToolInputError, match=r"takes 1 or 2 keys \(gene or gene,tissue\); got 0"):
        agent_tools.resolve_index(ctx, "mixed", 0)


def test_unknown_index_refreshes_once_then_errors(ctx, monkeypatch):
    calls = []
    monkeypatch.setattr(agent_tools.index.Index, "list_indexes", lambda e, filter_built=False: calls.append(1) or [])
    with pytest.raises(ToolInputError, match="unknown index 'nope'; call list_indexes"):
        agent_tools.resolve_index(ctx, "nope", 1)
    assert calls == [1]


def test_a_miss_picks_up_an_index_added_since_startup(ctx, db):
    db.indexes[("fresh", 1)] = Index("fresh", "Fresh", "fresh/", "gene", BUILT, False)

    found = agent_tools.resolve_index(ctx, "fresh", 1)

    assert found is db.indexes[("fresh", 1)]
    assert db.reads == 1
    # the refresh is shared: later calls, and the HTTP routes, see it too
    assert ("fresh", 1) in ctx.indexes


def test_a_miss_picks_up_an_arity_added_since_startup(ctx, db):
    db.indexes[("gene-finder", 3)] = Index(
        "gene-finder", "GeneFinder3", "finder3/", "phenotype,ancestry,sex", BUILT, False)

    assert agent_tools.resolve_index(ctx, "gene-finder", 3) is db.indexes[("gene-finder", 3)]


def test_refresh_loads_unbuilt_indexes_too(ctx, monkeypatch):
    seen = []

    def list_indexes(engine, filter_built=True):
        seen.append(filter_built)
        return []

    monkeypatch.setattr(agent_tools.index.Index, "list_indexes", list_indexes)
    with pytest.raises(ToolInputError):
        agent_tools.resolve_index(ctx, "nope", 1)

    # otherwise "not built" could never be told apart from "unknown"
    assert seen == [False]


@pytest.mark.parametrize("name", ["pending-index", "mixed"])
def test_unbuilt_index_is_refused(ctx, name):
    arity = 1 if name == "pending-index" else 2
    with pytest.raises(ToolInputError, match=f"index '{name}' is not built"):
        agent_tools.resolve_index(ctx, name, arity)


# --- anonymous access ------------------------------------------------------

def test_anonymous_restrictions_ignore_tokens(ctx, monkeypatch):
    seen = {}
    monkeypatch.setattr(agent_tools, "restricted_keywords", lambda eng, req: seen.setdefault("req", req) and {})
    ctx.portal = MagicMock()
    agent_tools.anonymous_restrictions(ctx)
    assert seen["req"].headers.get("x-bioindex-access-token") is None
    assert seen["req"].query_params.get("access_token") is None


def test_anonymous_restrictions_are_the_portals_when_there_is_one(ctx, monkeypatch):
    ctx.portal = MagicMock()
    asked = []
    restricted = {"phenotype": {"secret"}}
    monkeypatch.setattr(agent_tools, "restricted_keywords", lambda eng, req: asked.append((eng, req)) or restricted)

    assert agent_tools.anonymous_restrictions(ctx) == restricted
    assert asked == [(ctx.portal, agent_tools.ANONYMOUS)]


def test_no_portal_means_nothing_to_restrict(ctx, monkeypatch):
    def boom(eng, req):
        raise AssertionError("must not look up restrictions without a portal")

    monkeypatch.setattr(agent_tools, "restricted_keywords", boom)
    assert ctx.portal is None
    assert agent_tools.anonymous_restrictions(ctx) is None


# --- restrictions_fingerprint ------------------------------------------------

def test_nothing_restricted_is_the_fingerprint_of_no_keywords():
    empty = hashlib.sha256(b"[]").hexdigest()[:16]

    assert agent_tools.restrictions_fingerprint(None) == empty
    assert agent_tools.restrictions_fingerprint({}) == empty


def test_the_fingerprint_is_the_sorted_keywords_as_json():
    restricted = {"phenotype": {"T2D", "BMI"}, "dataset": {"x"}}
    expected = hashlib.sha256(b'[["dataset",["x"]],["phenotype",["BMI","T2D"]]]').hexdigest()[:16]

    assert agent_tools.restrictions_fingerprint(restricted) == expected


def test_the_fingerprint_does_not_depend_on_order():
    one = {"phenotype": {"a", "b", "c"}, "dataset": {"x", "y"}}
    other = {"dataset": ["y", "x"], "phenotype": ["c", "a", "b"]}

    assert agent_tools.restrictions_fingerprint(one) == agent_tools.restrictions_fingerprint(other)


@pytest.mark.parametrize("changed", [
    {"phenotype": {"a"}},
    {"phenotype": {"a", "b", "c"}},
    {"dataset": {"a", "b"}},
    {"phenotype": {"a", "b"}, "dataset": {"x"}},
])
def test_any_change_in_what_is_restricted_changes_the_fingerprint(changed):
    base = {"phenotype": {"a", "b"}}

    assert agent_tools.restrictions_fingerprint(changed) != agent_tools.restrictions_fingerprint(base)


def test_values_of_mixed_types_still_have_a_fingerprint():
    # the restriction rows are JSON, so a value need not be a string
    assert len(agent_tools.restrictions_fingerprint({"n": {1, "1", None}})) == 16


# --- match_keys ------------------------------------------------------------

def test_match_keys_reports_more(ctx, monkeypatch):
    monkeypatch.setattr(agent_tools.query, "match", lambda *a, **k: ["T1D", "T2D", "T2DadjBMI"])
    assert agent_tools.match_keys(ctx, "gene-finder", ["T"])["more"] is True


def test_match_keys_result_shape_and_a_short_page(ctx, monkeypatch):
    monkeypatch.setattr(agent_tools.query, "match", lambda *a, **k: ["T1D", "T2D"])

    out = agent_tools.match_keys(ctx, "gene-finder", ["T"])

    assert out == {"index": "gene-finder", "keys": ["T"], "matches": ["T1D", "T2D"], "more": False}


def test_match_keys_picks_the_index_by_how_many_keys_it_is_given(ctx, monkeypatch):
    seen = []
    monkeypatch.setattr(agent_tools.query, "match", lambda *a, **k: seen.append(a) or [])

    agent_tools.match_keys(ctx, "gene-finder", ["T2D", "EU"])

    config, engine, idx, q, after, page_size = seen[0]
    assert (config, engine) == (ctx.config, ctx.engine)
    assert idx is ctx.indexes[("gene-finder", 2)]
    assert q == ["T2D", "EU"]
    assert after is None


@pytest.mark.parametrize("limit,page_size", [(None, 3), (2, 2), (3, 3), (50, 3)])
def test_match_keys_page_is_the_smaller_of_limit_and_match_limit(ctx, monkeypatch, limit, page_size):
    seen = []
    monkeypatch.setattr(agent_tools.query, "match", lambda *a, **k: seen.append(a[-1]) or [])

    agent_tools.match_keys(ctx, "gene-finder", ["T"], limit)

    assert seen == [page_size]


def test_match_keys_more_is_about_the_page_that_was_asked_for(ctx, monkeypatch):
    monkeypatch.setattr(agent_tools.query, "match", lambda *a, **k: ["T1D", "T2D"])

    assert agent_tools.match_keys(ctx, "gene-finder", ["T"], limit=2)["more"] is True
    assert agent_tools.match_keys(ctx, "gene-finder", ["T"], limit=3)["more"] is False


@pytest.mark.parametrize("limit", [0, -1])
def test_match_keys_limit_below_one_is_refused_before_any_work(ctx, monkeypatch, limit):
    def boom(*a, **k):
        raise AssertionError("must not query")

    monkeypatch.setattr(agent_tools.query, "match", boom)
    with pytest.raises(ToolInputError, match="limit must be at least 1"):
        agent_tools.match_keys(ctx, "gene-finder", ["T"], limit)


def test_match_keys_on_a_locus_index_is_a_tool_input_error(ctx):
    # the real query.match refuses a locus in the final key, with a ValueError
    with pytest.raises(ToolInputError, match="Too few/many keys"):
        agent_tools.match_keys(ctx, "variant-regions", ["T2D", "10:1-2"])


def test_match_keys_wrong_arity_names_the_choices(ctx):
    with pytest.raises(ToolInputError, match=r"takes 1 or 2 keys"):
        agent_tools.match_keys(ctx, "gene-finder", ["a", "b", "c"])


def test_match_keys_value_errors_become_tool_input_errors(ctx, monkeypatch):
    def refuse(*a, **k):
        raise ValueError("no way")

    monkeypatch.setattr(agent_tools.query, "match", refuse)
    with pytest.raises(ToolInputError, match="^no way$") as raised:
        agent_tools.match_keys(ctx, "gene-finder", ["T"])
    assert isinstance(raised.value.__cause__, ValueError)


def test_match_keys_lets_infrastructure_failures_through_unchanged(ctx, monkeypatch):
    failure = RuntimeError("db down")

    def down(*a, **k):
        raise failure

    monkeypatch.setattr(agent_tools.query, "match", down)
    with pytest.raises(RuntimeError) as raised:
        agent_tools.match_keys(ctx, "gene-finder", ["T"])
    assert raised.value is failure


# --- count -----------------------------------------------------------------

def test_count_estimates_from_the_reader_and_echoes_the_request(ctx, monkeypatch):
    reader = make_reader(monkeypatch, [[{"i": i} for i in range(7)]])
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    out = agent_tools.count(ctx, "gene-finder", ["T2D"])

    # the whole source fit in the sample, so the count is exact
    assert out == {"index": "gene-finder", "keys": ["T2D"], "estimated_records": 7,
                   "bytes_total": reader.bytes_total}
    assert reader.bytes_total > 0


def test_count_builds_an_unrestricted_reader_like_the_http_route(ctx, monkeypatch):
    reader = make_reader(monkeypatch, [[{"i": 0}]])
    fetched = []
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: fetched.append((a, k)) or reader)
    ctx.portal = MagicMock()

    agent_tools.count(ctx, "gene-finder", ["T2D", "EU"])

    (args, kwargs), = fetched
    assert args == (ctx.config, ctx.engine, ctx.indexes[("gene-finder", 2)], ["T2D", "EU"])
    assert kwargs == {}


def test_count_extrapolates_when_the_sample_does_not_reach_the_end(ctx, monkeypatch):
    reader = make_reader(monkeypatch, [[{"i": i} for i in range(1000)]])
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    out = agent_tools.count(ctx, "gene-finder", ["T2D"])

    assert 900 <= out["estimated_records"] <= 1100
    assert out["bytes_total"] == reader.bytes_total


def test_count_refuses_an_unbuilt_index_before_reading(ctx, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("must not fetch")

    monkeypatch.setattr(agent_tools.query, "fetch", boom)
    with pytest.raises(ToolInputError, match="index 'pending-index' is not built"):
        agent_tools.count(ctx, "pending-index", ["x"])


def test_count_value_errors_become_tool_input_errors(ctx, monkeypatch):
    def refuse(*a, **k):
        raise ValueError("Invalid region: nowhere")

    monkeypatch.setattr(agent_tools.query, "fetch", refuse)
    with pytest.raises(ToolInputError, match="Invalid region: nowhere"):
        agent_tools.count(ctx, "variant-regions", ["T2D", "nowhere"])


def test_count_sampling_failures_are_not_blamed_on_the_caller(ctx, monkeypatch):
    # a ValueError while reading records is bad stored data (orjson's decode
    # error is one), not a key list the caller can fix
    def bad_line():
        raise ValueError("unexpected character: line 1 column 1")
        yield

    reader = SimpleNamespace(records=bad_line(), at_end=False, bytes_read=1, bytes_total=2)
    monkeypatch.setattr(agent_tools.query, "fetch", lambda *a, **k: reader)

    with pytest.raises(ValueError) as raised:
        agent_tools.count(ctx, "gene-finder", ["T2D"])
    assert not isinstance(raised.value, ToolInputError)


def test_count_lets_infrastructure_failures_through_unchanged(ctx, monkeypatch):
    def down(*a, **k):
        raise ConnectionError("s3 down")

    monkeypatch.setattr(agent_tools.query, "fetch", down)
    with pytest.raises(ConnectionError):
        agent_tools.count(ctx, "gene-finder", ["T2D"])


# --- lookup_rsid -----------------------------------------------------------

def test_lookup_rsid_returns_the_variant_as_found(ctx, monkeypatch):
    item = {"rsid": "rs7903146", "varid": "10:114758349:C:T"}
    asked = []
    monkeypatch.setattr(agent_tools.aws, "look_up_var_id", lambda rsid, table: asked.append((rsid, table)) or item)

    out = agent_tools.lookup_rsid(ctx, "rs7903146")

    assert out == {"rsid": "rs7903146", "variant": item}
    assert out["variant"] is item
    assert asked == [("rs7903146", "t")]


def test_unknown_rsid(ctx, monkeypatch):
    monkeypatch.setattr(agent_tools.aws, "look_up_var_id", lambda rsid, table: None)
    with pytest.raises(ToolInputError, match="unknown rsID 'rs1'"):
        agent_tools.lookup_rsid(ctx, "rs1")


# --- the module itself -----------------------------------------------------

def test_tool_input_error_is_a_value_error():
    assert issubclass(ToolInputError, ValueError)


TRANSPORTS = {"fastapi", "starlette", "mcp"}


def _is_api(name):
    return name == "bioindex.api" or name.startswith("bioindex.api.")


def _imported_names(source, package):
    """
    Every module a source imports, with a relative import resolved against the
    package the source lives in. `from . import x` and `from bioindex import x`
    may each name a submodule, so those count as imports of it too.
    """
    parts = package.split(".")
    imported = set()

    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            imported.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = parts[:len(parts) - (node.level - 1)] if node.level else []
            target = ".".join(base + ([node.module] if node.module else []))
            imported.add(target)
            imported.update(f"{target}.{a.name}" for a in node.names)

    return imported


def test_the_module_is_transport_free():
    imported = _imported_names(inspect.getsource(agent_tools), agent_tools.__package__)

    assert not {name.split(".")[0] for name in imported} & TRANSPORTS
    assert not any(_is_api(name) for name in imported)


def test_the_import_check_sees_relative_imports():
    # the check above is only worth having if `..api` cannot slip past it
    imported = _imported_names("from ..api import portal\nfrom . import aws\nimport fastapi", "bioindex.lib")

    assert "bioindex.api" in imported
    assert "bioindex.api.portal" in imported
    assert "bioindex.lib.aws" in imported
    assert "fastapi" in imported

    assert any(_is_api(name) for name in _imported_names("from .. import api", "bioindex.lib"))
    assert not any(_is_api(name) for name in _imported_names("from .portal_meta import x", "bioindex.lib"))


def test_importing_the_module_loads_no_transport():
    # what it imports in turn counts too: a lib module that pulled in the web
    # layer would drag FastAPI into whatever else uses the tools
    root = pathlib.Path(__file__).resolve().parents[2]
    code = (
        "import sys, bioindex.lib.agent_tools\n"
        f"loaded = sorted(m for m in sys.modules if m.split('.')[0] in {sorted(TRANSPORTS)!r} or m.startswith('bioindex.api'))\n"
        "print(loaded)\n"
        "sys.exit(1 if loaded else 0)\n"
    )

    run = subprocess.run([sys.executable, "-c", code], cwd=root, env={**os.environ, "PYTHONPATH": str(root)},
                         capture_output=True, text=True)

    assert run.returncode == 0, run.stdout + run.stderr
