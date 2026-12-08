import inspect
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import orjson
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
        ("regions", 1): Index("regions", "Regions", "regions/", "chromosome:start-end", BUILT, False),
        ("variants", 1): Index("variants", "Variants", "variants/", "varId=$chr:$pos", BUILT, False),
        ("snps", 1): Index("snps", "Snps", "snps/", "dbSNP", BUILT, False),
        ("snps", 2): Index("snps", "Snps2", "snps2/", "dbSNP,chromosome:position", BUILT, False),
        ("pending-index", 1): Index("pending-index", "Pending", "pending/", "gene", ZERO_DATETIME, False),
        ("mixed", 1): Index("mixed", "Mixed", "mixed/", "gene", None, False),
        ("mixed", 2): Index("mixed", "Mixed2", "mixed2/", "gene,tissue", BUILT, False),
    }


@pytest.fixture(autouse=True)
def fresh_cache():
    agent_tools._DESCRIBE_CACHE.clear()
    yield
    agent_tools._DESCRIBE_CACHE.clear()


@pytest.fixture
def db(monkeypatch):
    held = SimpleNamespace(indexes=_indexes(), reads=0)

    def list_indexes(engine, filter_built=False):
        held.reads += 1
        return list(held.indexes.values())

    monkeypatch.setattr(agent_tools.index.Index, "list_indexes", list_indexes)
    return held


RESTRICTED = {"phenotype": {"secret"}}


@pytest.fixture
def ctx(db, monkeypatch):
    config = SimpleNamespace(match_limit=3)
    # no portal database to ask which keywords are restricted: a test that
    # cares sets them on the context
    monkeypatch.setattr(agent_tools, "anonymous_restrictions", lambda c: getattr(c, "restricted", RESTRICTED))
    return PortalContext(name="p", config=config, engine=MagicMock(), indexes=dict(db.indexes))


@pytest.fixture
def sampled(monkeypatch):
    """
    Stand in for the S3 read and the database: the records one sample returns,
    the generation the index is at, and every call made.
    """
    held = SimpleNamespace(
        records=[{"g": "a"}], generation="gen-1", fetches=[], matches=[], generations=[], keys=["k1", "k2"],
        locked_during_io=[],
    )

    def fetch_all(config, found, restricted=None, key_limit=None, **rest):
        held.fetches.append(SimpleNamespace(index=found, restricted=restricted, key_limit=key_limit))
        held.locked_during_io.append(agent_tools._DESCRIBE_LOCK.locked())
        return SimpleNamespace(records=iter(list(held.records)))

    def match(config, engine, found, q, after=None, limit=None):
        held.matches.append(SimpleNamespace(index=found, q=q, limit=limit))
        held.locked_during_io.append(agent_tools._DESCRIBE_LOCK.locked())

        if isinstance(held.keys, Exception):
            raise held.keys

        return list(held.keys)

    def generation(engine, name, *rest):
        held.generations.append(name)
        held.locked_during_io.append(agent_tools._DESCRIBE_LOCK.locked())
        return held.generation

    monkeypatch.setattr(agent_tools.query, "fetch_all", fetch_all)
    monkeypatch.setattr(agent_tools.query, "match", match)
    monkeypatch.setattr(agent_tools, "index_generation", generation)
    return held


# --- describe_index: fields ------------------------------------------------

def test_describe_infers_types_and_examples(ctx, sampled):
    sampled.records = [{"p": 1}, {"p": 0.5, "g": "A"}, {"p": None}]

    out = agent_tools.describe_index(ctx, "gene-finder")

    assert out["fields"] == {
        "p": {"type": "integer|number", "example": 1},
        "g": {"type": "string", "example": "A"},
    }


def test_describe_names_every_json_type(ctx, sampled):
    sampled.records = [{
        "flag": True, "n": 3, "x": 1.5, "s": "text", "o": {"a": 1}, "l": [1, 2], "z": None,
    }]

    fields = agent_tools.describe_index(ctx, "gene-finder")["fields"]

    assert {name: f["type"] for name, f in fields.items()} == {
        "flag": "boolean", "n": "integer", "x": "number", "s": "string", "o": "object", "l": "array", "z": "null",
    }


def test_a_boolean_is_not_also_an_integer(ctx, sampled):
    sampled.records = [{"f": True}, {"f": 2}]

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"]["f"]["type"] == "boolean|integer"


def test_mixed_types_are_joined_in_sorted_order(ctx, sampled):
    sampled.records = [{"v": "a"}, {"v": [1]}, {"v": 2}, {"v": {"k": 1}}]

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"]["v"]["type"] == "array|integer|object|string"


def test_a_null_is_left_out_of_a_field_that_has_any_other_value(ctx, sampled):
    sampled.records = [{"p": None}, {"p": 2}]

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"]["p"] == {"type": "integer", "example": 2}


def test_a_field_that_is_always_null_is_null(ctx, sampled):
    sampled.records = [{"p": None}, {"p": None}]

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"]["p"] == {"type": "null", "example": None}


def test_a_field_missing_from_a_record_is_not_a_null(ctx, sampled):
    sampled.records = [{"a": 1}, {"b": "x"}]

    fields = agent_tools.describe_index(ctx, "gene-finder")["fields"]

    assert fields == {"a": {"type": "integer", "example": 1}, "b": {"type": "string", "example": "x"}}


def test_the_example_is_the_first_non_null_value(ctx, sampled):
    sampled.records = [{"p": None}, {"p": 7}, {"p": 8}]

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"]["p"]["example"] == 7


def test_a_long_string_example_is_cut_to_80_characters(ctx, sampled):
    sampled.records = [{"s": "x" * 200}]

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"]["s"]["example"] == "x" * 80


def test_a_small_nested_example_is_kept_whole(ctx, sampled):
    sampled.records = [{"o": {"a": ["y", 2]}, "l": [1, {"b": 2}, None]}]

    fields = agent_tools.describe_index(ctx, "gene-finder")["fields"]

    assert fields["o"]["example"] == {"a": ["y", 2]}
    assert fields["l"]["example"] == [1, {"b": 2}, None]


def test_a_nested_string_is_cut_to_80_characters(ctx, sampled):
    sampled.records = [{"o": {"a": ["y" * 200]}, "l": [{"b": "z" * 81}]}]

    fields = agent_tools.describe_index(ctx, "gene-finder")["fields"]

    assert fields["o"]["example"] == {"a": ["y" * 80]}
    assert fields["l"]["example"] == [{"b": "z" * 80}]


def test_a_long_list_example_shows_its_first_items_and_how_many_more(ctx, sampled):
    sampled.records = [{"l": list(range(100)), "n": [[1, 2, 3, 4]]}]

    fields = agent_tools.describe_index(ctx, "gene-finder")["fields"]

    assert fields["l"]["example"] == [0, 1, 2, "…[+97 more]"]
    assert fields["n"]["example"] == [[1, 2, 3, "…[+1 more]"]]


def test_a_big_object_example_shows_its_first_keys_and_how_many_more(ctx, sampled):
    sampled.records = [{"o": {f"k{i}": i for i in range(20)}}]

    example = agent_tools.describe_index(ctx, "gene-finder")["fields"]["o"]["example"]

    assert example == {"k0": 0, "k1": 1, "k2": 2, "…": "[+17 more keys]"}


def test_a_deeply_nested_example_only_names_what_is_below(ctx, sampled):
    sampled.records = [{"o": {"a": {"b": {"c": 1}}, "l": [[1, 2]]}}]

    example = agent_tools.describe_index(ctx, "gene-finder")["fields"]["o"]["example"]

    assert example == {"a": {"b": "…[1 keys]"}, "l": ["…[2 items]"]}


def test_a_fat_index_is_still_described_within_the_result_cap(ctx, sampled):
    # every field a long list of wide objects of long strings, nested again
    wide = {f"key{i}": "v" * 200 for i in range(20)}
    record = {f"field{i}": [dict(wide, nested=[wide] * 5)] * 50 for i in range(40)}
    sampled.records = [record]

    out = agent_tools.describe_index(ctx, "gene-finder")
    size = len(orjson.dumps(out))

    assert len(out["fields"]) == 40
    assert size < 64 * 1024, size


def test_an_empty_index_has_no_fields(ctx, sampled):
    sampled.records = []

    assert agent_tools.describe_index(ctx, "gene-finder")["fields"] == {}


def test_a_sample_reads_one_object_as_an_anonymous_reader(ctx, sampled):
    agent_tools.describe_index(ctx, "gene-finder")

    (fetch,) = sampled.fetches
    assert fetch.index is ctx.indexes[("gene-finder", 1)]
    assert fetch.restricted is RESTRICTED
    assert fetch.key_limit == 1


def test_a_sample_stops_at_200_records_and_closes_the_reader(ctx, monkeypatch):
    # built on a real reader, whose generator holds a stream open until closed
    records = [{"n": i} for i in range(300)]
    records[250]["late"] = True
    readers = []

    def fetch_all(config, found, restricted=None, key_limit=None, **rest):
        readers.append(make_reader(monkeypatch, [records]))
        return readers[-1]

    monkeypatch.setattr(agent_tools.query, "fetch_all", fetch_all)
    monkeypatch.setattr(agent_tools.query, "match", lambda *a, **k: [])
    monkeypatch.setattr(agent_tools, "index_generation", lambda engine, name, *rest: "g")

    out = agent_tools.describe_index(ctx, "gene-finder")

    assert "late" not in out["fields"]
    assert out["fields"]["n"] == {"type": "integer", "example": 0}
    assert readers[0].count == 200
    assert inspect.getgeneratorstate(readers[0].records) == inspect.GEN_CLOSED


def test_a_failed_read_still_closes_the_reader(ctx, monkeypatch):
    closed = []

    class Records:
        def __iter__(self):
            return self

        def __next__(self):
            raise OSError("s3 went away")

        def close(self):
            closed.append(True)

    monkeypatch.setattr(agent_tools.query, "fetch_all", lambda *a, **k: SimpleNamespace(records=Records()))
    monkeypatch.setattr(agent_tools, "index_generation", lambda engine, name, *rest: "g")

    with pytest.raises(OSError):
        agent_tools.describe_index(ctx, "gene-finder")

    assert closed == [True]


# --- describe_index: the rest of the description ---------------------------

def test_describe_reports_every_arity_the_way_list_indexes_does(ctx, sampled):
    out = agent_tools.describe_index(ctx, "gene-finder")

    assert out["index"] == "gene-finder"
    assert out["keys"] == [["phenotype"], ["phenotype", "ancestry"]]
    assert out["locus"] is False
    assert out["locus_format"] is None


def test_describe_has_the_documented_shape(ctx, sampled):
    assert set(agent_tools.describe_index(ctx, "gene-finder")) == {
        "index", "keys", "locus", "locus_format", "fields", "example_keys"}


def test_example_keys_come_from_the_first_key_column(ctx, sampled):
    sampled.keys = ["T2D", "BMI"]

    out = agent_tools.describe_index(ctx, "gene-finder")

    assert out["example_keys"] == ["T2D", "BMI"]
    (match,) = sampled.matches
    assert match.index is ctx.indexes[("gene-finder", 1)]
    assert match.q == ["_"]
    assert match.limit == 10


def test_a_locus_first_index_has_no_example_keys(ctx, sampled):
    out = agent_tools.describe_index(ctx, "regions")

    assert out["example_keys"] == []
    assert out["locus"] is True
    assert sampled.matches == []


def test_a_match_the_query_layer_refuses_is_no_example_keys(ctx, sampled):
    # a description is still useful without them, so it does not fail the call
    sampled.keys = ValueError("Too few/many keys for index schema")
    sampled.records = [{"g": "a"}]

    out = agent_tools.describe_index(ctx, "gene-finder")

    assert out["example_keys"] == []
    assert out["fields"] == {"g": {"type": "string", "example": "a"}}


def test_locus_format_for_a_plain_locus(ctx, sampled):
    out = agent_tools.describe_index(ctx, "regions")

    assert out["locus_format"] == "chr:start-end, chr:pos, or a gene symbol"


def test_locus_format_for_a_template_locus_names_the_template(ctx, sampled):
    out = agent_tools.describe_index(ctx, "variants")

    assert out["locus"] is True
    assert out["locus_format"] == "varId=$chr:$pos (template id)"
    assert out["example_keys"] == []


def test_a_locus_in_any_arity_makes_the_index_a_locus_index(ctx, sampled):
    # sampled and keyed from the one-key variant, which has no locus, as list_indexes reports it
    out = agent_tools.describe_index(ctx, "snps")

    assert out["keys"] == [["dbSNP"], ["dbSNP", "chromosome:position"]]
    assert out["locus"] is True
    assert out["locus_format"] == "chr:start-end, chr:pos, or a gene symbol"
    assert sampled.fetches[0].index is ctx.indexes[("snps", 1)]


def test_it_samples_the_lowest_arity_that_is_built(ctx, sampled):
    out = agent_tools.describe_index(ctx, "mixed")

    assert sampled.fetches[0].index is ctx.indexes[("mixed", 2)]
    assert sampled.matches[0].index is ctx.indexes[("mixed", 2)]
    # an arity that is not built is still a way to query it, as list_indexes shows
    assert out["keys"] == [["gene"], ["gene", "tissue"]]


def test_the_lowest_arity_wins_whatever_the_dict_order(ctx, sampled):
    ctx.indexes = dict(reversed(list(ctx.indexes.items())))

    agent_tools.describe_index(ctx, "gene-finder")

    assert sampled.fetches[0].index is ctx.indexes[("gene-finder", 1)]


def test_an_index_with_no_built_arity_is_an_error_before_any_read(ctx, sampled):
    with pytest.raises(ToolInputError, match="index 'pending-index' is not built"):
        agent_tools.describe_index(ctx, "pending-index")

    assert sampled.generations == []
    assert sampled.fetches == []
    assert sampled.matches == []


def test_an_unknown_index_refreshes_once_then_errors(ctx, db, sampled):
    with pytest.raises(ToolInputError, match="unknown index 'nope'; call list_indexes"):
        agent_tools.describe_index(ctx, "nope")

    assert db.reads == 1


def test_an_index_added_since_startup_is_found_by_a_refresh(ctx, db, sampled):
    db.indexes[("fresh", 1)] = Index("fresh", "Fresh", "fresh/", "gene", BUILT, False)

    out = agent_tools.describe_index(ctx, "fresh")

    assert out["keys"] == [["gene"]]
    assert db.reads == 1


def test_a_known_index_does_not_refresh(ctx, db, sampled):
    agent_tools.describe_index(ctx, "gene-finder")

    assert db.reads == 0


# --- describe_index: the cache ---------------------------------------------

def test_describe_caches_per_generation(ctx, sampled):
    first = agent_tools.describe_index(ctx, "gene-finder")
    second = agent_tools.describe_index(ctx, "gene-finder")

    assert first == second
    assert len(sampled.fetches) == 1
    assert len(sampled.matches) == 1

    sampled.generation = "gen-2"
    sampled.records = [{"g": "b", "h": 1}]
    third = agent_tools.describe_index(ctx, "gene-finder")

    assert len(sampled.fetches) == 2
    assert set(third["fields"]) == {"g", "h"}


def test_a_change_in_restrictions_is_a_new_description(ctx, sampled):
    # a keyword restricted since the last build must not stay visible in a cached example
    sampled.records = [{"phenotype": "secret"}]
    ctx.restricted = None
    agent_tools.describe_index(ctx, "gene-finder")

    sampled.records = [{"phenotype": "public"}]
    ctx.restricted = {"phenotype": {"secret"}}
    out = agent_tools.describe_index(ctx, "gene-finder")

    assert len(sampled.fetches) == 2
    assert sampled.fetches[1].restricted == {"phenotype": {"secret"}}
    assert out["fields"]["phenotype"]["example"] == "public"


def test_the_same_restrictions_however_gathered_share_a_description(ctx, sampled):
    ctx.restricted = {"phenotype": {"a", "b"}, "dataset": {"x"}}
    agent_tools.describe_index(ctx, "gene-finder")

    ctx.restricted = {"dataset": {"x"}, "phenotype": {"b", "a"}}
    agent_tools.describe_index(ctx, "gene-finder")

    assert len(sampled.fetches) == 1


def test_the_generation_is_asked_of_the_index_by_name(ctx, sampled):
    agent_tools.describe_index(ctx, "gene-finder")

    assert sampled.generations == ["gene-finder"]


def test_two_portals_with_the_same_index_name_do_not_share_a_description(ctx, sampled):
    other = PortalContext(name="q", config=ctx.config, engine=MagicMock(), indexes=dict(ctx.indexes))

    agent_tools.describe_index(ctx, "gene-finder")
    agent_tools.describe_index(other, "gene-finder")

    assert len(sampled.fetches) == 2


def test_a_caller_cannot_change_what_is_cached(ctx, sampled):
    sampled.records = [{"o": {"a": 1}}]

    first = agent_tools.describe_index(ctx, "gene-finder")
    first["fields"]["o"]["example"]["a"] = 99
    first["keys"].append(["spoiled"])
    first["example_keys"].append("spoiled")

    second = agent_tools.describe_index(ctx, "gene-finder")

    assert second["fields"]["o"]["example"] == {"a": 1}
    assert second["keys"] == [["phenotype"], ["phenotype", "ancestry"]]
    assert second["example_keys"] == ["k1", "k2"]


def test_the_cache_lock_is_never_held_during_io(ctx, sampled):
    agent_tools.describe_index(ctx, "gene-finder")

    # generation, fetch_all and match all ran, none of them with the lock held
    assert len(sampled.locked_during_io) == 3
    assert not any(sampled.locked_during_io)


def test_the_cache_is_bounded_and_drops_the_oldest(ctx, sampled):
    for n in range(260):
        sampled.generation = f"gen-{n}"
        agent_tools.describe_index(ctx, "gene-finder")

    assert len(agent_tools._DESCRIBE_CACHE) == 256
    assert len(sampled.fetches) == 260

    # the newest are still held, the oldest are not
    sampled.generation = "gen-259"
    agent_tools.describe_index(ctx, "gene-finder")
    assert len(sampled.fetches) == 260

    sampled.generation = "gen-0"
    agent_tools.describe_index(ctx, "gene-finder")
    assert len(sampled.fetches) == 261


# --- find_phenotypes -------------------------------------------------------

PHENOTYPES = [
    {"name": "T2D", "description": "Type 2 diabetes", "group": "diabetes", "dichotomous": 1},
    {"name": "T1D", "description": "Type 1 diabetes", "group": "diabetes", "dichotomous": 1},
    {"name": "BMI", "description": "Body mass index", "group": "anthropometric", "dichotomous": 0},
    {"name": "HbA1c", "description": None, "group": "glycemic", "dichotomous": 0},
    {"name": None, "description": "Unnamed trait", "group": "other", "dichotomous": 0},
]


@pytest.fixture
def portal_ctx(ctx, monkeypatch):
    ctx.portal = object()
    asked = []

    def query_phenotypes(portal, q=None):
        asked.append((portal, q))
        return list(PHENOTYPES), 0.01

    monkeypatch.setattr(agent_tools, "query_phenotypes", query_phenotypes)
    ctx.asked = asked
    return ctx


def _names(out):
    return [p["name"] for p in out["phenotypes"]]


def test_find_phenotypes_matches_all_tokens(portal_ctx):
    out = agent_tools.find_phenotypes(portal_ctx, "type 2")

    assert _names(out) == ["T2D"]
    assert out["more"] is False


def test_a_token_may_be_in_the_name_or_the_description(portal_ctx):
    out = agent_tools.find_phenotypes(portal_ctx, "t2d diabetes")

    assert _names(out) == ["T2D"]


def test_matching_ignores_case(portal_ctx):
    assert _names(agent_tools.find_phenotypes(portal_ctx, "BODY MASS")) == ["BMI"]
    assert _names(agent_tools.find_phenotypes(portal_ctx, "hba1C")) == ["HbA1c"]


def test_a_token_matches_inside_a_word(portal_ctx):
    assert _names(agent_tools.find_phenotypes(portal_ctx, "iabet")) == ["T2D", "T1D"]


def test_a_missing_name_or_description_does_not_break_matching(portal_ctx):
    assert _names(agent_tools.find_phenotypes(portal_ctx, "unnamed")) == [None]
    assert _names(agent_tools.find_phenotypes(portal_ctx, "hba1c")) == ["HbA1c"]


def test_a_token_cannot_match_across_the_name_and_the_description(portal_ctx):
    # "T2D" ends one field and "Type" starts the other; no single token spans them
    assert agent_tools.find_phenotypes(portal_ctx, "t2dtype")["phenotypes"] == []


def test_no_text_matches_every_phenotype_in_the_order_given(portal_ctx):
    out = agent_tools.find_phenotypes(portal_ctx)

    assert out["phenotypes"] == PHENOTYPES
    assert out["more"] is False


def test_blank_text_is_no_text(portal_ctx):
    assert agent_tools.find_phenotypes(portal_ctx, "   ")["phenotypes"] == PHENOTYPES


def test_the_group_goes_to_the_portal_query(portal_ctx):
    agent_tools.find_phenotypes(portal_ctx, "type", group="T2D")
    agent_tools.find_phenotypes(portal_ctx)

    assert portal_ctx.asked == [(portal_ctx.portal, "T2D"), (portal_ctx.portal, None)]


def test_find_phenotypes_without_metadata_errors(ctx):
    assert ctx.portal is None

    with pytest.raises(ToolInputError, match="this portal has no phenotype metadata"):
        agent_tools.find_phenotypes(ctx, "type")


def _many(n):
    return [{"name": f"P{i}", "description": "trait", "group": "g", "dichotomous": 0} for i in range(n)]


@pytest.mark.parametrize("total,shown,more", [(99, 99, False), (100, 100, False), (101, 100, True), (250, 100, True)])
def test_find_phenotypes_caps_its_output_at_100(portal_ctx, monkeypatch, total, shown, more):
    monkeypatch.setattr(agent_tools, "query_phenotypes", lambda portal, q=None: (_many(total), 0.0))

    out = agent_tools.find_phenotypes(portal_ctx, "trait")

    assert len(out["phenotypes"]) == shown
    assert out["more"] is more
    # the first ones, in the order the portal gave them
    assert _names(out) == [f"P{i}" for i in range(shown)]


def test_more_counts_matches_not_every_phenotype(portal_ctx, monkeypatch):
    rows = _many(150) + [{"name": "odd", "description": "x", "group": "g", "dichotomous": 0}]
    monkeypatch.setattr(agent_tools, "query_phenotypes", lambda portal, q=None: (rows, 0.0))

    out = agent_tools.find_phenotypes(portal_ctx, "odd")

    assert _names(out) == ["odd"]
    assert out["more"] is False


# --- list_datasets ---------------------------------------------------------

def _dataset(name, description="", phenotypes=("T2D",), **rest):
    """
    A dataset as query_datasets gives it, every column filled in.
    """
    return {
        "name": name,
        "description": description,
        "community": "the community",
        "phenotypes": list(phenotypes),
        "ancestry": "EU",
        "ancestry_name": "European",
        "tech": "GWAS",
        "subjects": 1000,
        "access": "Open",
        "new": True,
        "pmid": "12345",
        "added": datetime(2024, 5, 6),
        **rest,
    }


DATASETS = [
    _dataset("DIAGRAM", "Type 2 diabetes meta-analysis", ["T2D", "BMI"]),
    _dataset("MAGIC", "Glycemic traits in Europeans", ["FG", "HbA1c"]),
    _dataset("UKBB", None, ["T2D2", "BMI"]),
    _dataset(None, "Unnamed study of type 2 diabetes", ["T2D"]),
]


@pytest.fixture
def datasets_ctx(portal_ctx, monkeypatch):
    portal_ctx.config.mcp_max_string = 500
    portal_ctx.datasets = list(DATASETS)
    asked = []

    def query_datasets(portal, q=None):
        asked.append((portal, q))
        return list(portal_ctx.datasets), 0.5

    monkeypatch.setattr(agent_tools, "query_datasets", query_datasets)
    portal_ctx.asked = asked
    return portal_ctx


def _dataset_names(out):
    return [d["name"] for d in out["datasets"]]


def test_list_datasets_gives_what_an_agent_needs_to_pick_one(datasets_ctx):
    out = agent_tools.list_datasets(datasets_ctx)

    assert out["datasets"][0] == {
        "name": "DIAGRAM",
        "description": "Type 2 diabetes meta-analysis",
        "phenotypes": ["T2D", "BMI"],
        "ancestry": "EU",
        "ancestry_name": "European",
        "tech": "GWAS",
        "subjects": 1000,
        "pmid": "12345",
    }
    assert out["more"] is False


def test_list_datasets_asks_the_portal_for_the_group(datasets_ctx):
    agent_tools.list_datasets(datasets_ctx, "md")
    agent_tools.list_datasets(datasets_ctx)

    assert datasets_ctx.asked == [(datasets_ctx.portal, "md"), (datasets_ctx.portal, None)]


def test_list_datasets_text_needs_every_word_in_the_name_or_description(datasets_ctx):
    assert _dataset_names(agent_tools.list_datasets(datasets_ctx, text="type 2")) == ["DIAGRAM", None]
    assert _dataset_names(agent_tools.list_datasets(datasets_ctx, text="DIAGRAM diabetes")) == ["DIAGRAM"]
    assert _dataset_names(agent_tools.list_datasets(datasets_ctx, text="ukbb")) == ["UKBB"]
    assert _dataset_names(agent_tools.list_datasets(datasets_ctx, text="GLYCEMIC europe")) == ["MAGIC"]
    assert agent_tools.list_datasets(datasets_ctx, text="glycemic diabetes")["datasets"] == []


def test_list_datasets_phenotype_is_an_exact_name(datasets_ctx):
    assert _dataset_names(agent_tools.list_datasets(datasets_ctx, phenotype="T2D")) == ["DIAGRAM", None]
    assert _dataset_names(agent_tools.list_datasets(datasets_ctx, phenotype="BMI")) == ["DIAGRAM", "UKBB"]
    assert agent_tools.list_datasets(datasets_ctx, phenotype="T2")["datasets"] == []
    assert agent_tools.list_datasets(datasets_ctx, phenotype="t2d")["datasets"] == []


def test_list_datasets_filters_combine(datasets_ctx):
    out = agent_tools.list_datasets(datasets_ctx, text="diabetes", phenotype="BMI")

    assert _dataset_names(out) == ["DIAGRAM"]


@pytest.mark.parametrize("total,limit,shown,more", [
    (60, None, 50, True), (50, None, 50, False), (3, 2, 2, True), (2, 2, 2, False), (250, 200, 200, True),
])
def test_list_datasets_shows_a_page_and_says_if_there_is_more(datasets_ctx, total, limit, shown, more):
    datasets_ctx.datasets = [_dataset(f"D{i}") for i in range(total)]

    out = agent_tools.list_datasets(datasets_ctx, **({} if limit is None else {"limit": limit}))

    assert _dataset_names(out) == [f"D{i}" for i in range(shown)]
    assert out["more"] is more


def test_more_counts_matches_not_every_dataset(datasets_ctx):
    datasets_ctx.datasets = [_dataset(f"D{i}") for i in range(60)] + [_dataset("odd", "an odd one")]

    out = agent_tools.list_datasets(datasets_ctx, text="odd", limit=1)

    assert _dataset_names(out) == ["odd"] and out["more"] is False


@pytest.mark.parametrize("limit", [0, -1, 201])
def test_list_datasets_limit_out_of_range_is_refused_before_any_read(datasets_ctx, limit):
    with pytest.raises(ToolInputError, match="limit must be between 1 and 200"):
        agent_tools.list_datasets(datasets_ctx, limit=limit)

    assert datasets_ctx.asked == []


def test_list_datasets_clips_long_strings(datasets_ctx):
    datasets_ctx.config.mcp_max_string = 10
    datasets_ctx.datasets = [_dataset("D", "d" * 30, ["P" * 12])]

    (dataset,) = agent_tools.list_datasets(datasets_ctx)["datasets"]

    assert dataset["description"] == "d" * 10 + "…[+20 chars]"
    assert dataset["phenotypes"] == ["P" * 10 + "…[+2 chars]"]


def test_list_datasets_shows_the_first_phenotypes_and_how_many_more(datasets_ctx):
    datasets_ctx.datasets = [_dataset("D", phenotypes=[f"P{i}" for i in range(300)])]

    out = agent_tools.list_datasets(datasets_ctx, phenotype="P299")

    (dataset,) = out["datasets"]
    assert dataset["phenotypes"] == [f"P{i}" for i in range(10)] + ["…[+290 more]"]


def test_a_full_page_of_fat_datasets_fits_the_default_result_cap(datasets_ctx):
    # long descriptions and hundreds of phenotypes each, at the default settings
    datasets_ctx.datasets = [
        _dataset(f"dataset-{i:04}", "d" * 3000, [f"phenotype-{j}" for j in range(400)], community="c" * 3000)
        for i in range(300)
    ]

    out = agent_tools.list_datasets(datasets_ctx)
    size = len(orjson.dumps(out))

    assert len(out["datasets"]) == 50 and out["more"] is True
    # comfortably: well clear of the 64 KiB cap, with room for the envelope
    assert size < 48 * 1024, size


def test_list_datasets_without_metadata_errors(ctx):
    with pytest.raises(ToolInputError, match="this portal has no phenotype metadata"):
        agent_tools.list_datasets(ctx)
