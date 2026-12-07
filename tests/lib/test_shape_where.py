from bioindex.lib.shape import compile_where, ShapeError
import pytest

R = {"gene": "SLC30A8", "pValue": 1e-9, "beta": -0.2, "note": None, "flag": True}

@pytest.mark.parametrize("clause,expected", [
    ({"field": "gene", "op": "=", "value": "SLC30A8"}, True),
    ({"field": "gene", "op": "!=", "value": "SLC30A8"}, False),
    ({"field": "pValue", "op": "<", "value": 5e-8}, True),
    ({"field": "pValue", "op": ">=", "value": 5e-8}, False),
    ({"field": "gene", "op": "in", "value": ["TCF7L2", "SLC30A8"]}, True),
    ({"field": "gene", "op": "contains", "value": "c30"}, True),     # case-insensitive
    ({"field": "note", "op": "is_null"}, True),
    ({"field": "missing", "op": "is_null"}, True),
    ({"field": "gene", "op": "not_null"}, True),
    ({"field": "missing", "op": "=", "value": 1}, False),            # missing field -> false
    ({"field": "gene", "op": "<", "value": 5}, False),               # non-number -> false, no raise
    ({"field": "flag", "op": ">", "value": 0}, False),               # bools are not numbers
])
def test_single_clause(clause, expected):
    assert compile_where([clause])(R) is expected

def test_clauses_are_anded():
    f = compile_where([{"field": "pValue", "op": "<", "value": 1},
                       {"field": "beta", "op": ">", "value": 0}])
    assert f(R) is False

def test_empty_matches_everything():
    assert compile_where(None)(R) and compile_where([])(R)

@pytest.mark.parametrize("bad", [
    [{"field": "gene", "op": "~", "value": 1}],
    [{"op": "=", "value": 1}],
    [{"field": "gene", "op": "in", "value": "x"}],
    [{"field": "gene", "op": "=", }],
])
def test_invalid_clause_names_its_position(bad):
    with pytest.raises(ShapeError, match=r"where\[0\]"):
        compile_where(bad)

@pytest.mark.parametrize("clause,expected", [
    ({"field": "gene", "op": "<", "value": "T"}, True),              # strings order against strings
    ({"field": "gene", "op": ">", "value": "T"}, False),
    ({"field": "pValue", "op": "<", "value": "1"}, False),           # number vs string -> false
    ({"field": "beta", "op": "contains", "value": "0.2"}, False),    # contains is for strings only
    ({"field": "gene", "op": "contains", "value": 30}, True),        # clause value is compared as a string
    ({"field": "missing", "op": "!=", "value": 1}, False),           # absent is not "different"
    ({"field": "note", "op": "not_null"}, False),
    ({"field": "missing", "op": "not_null"}, False),
])
def test_edge_clauses(clause, expected):
    assert compile_where([clause])(R) is expected

def test_error_names_the_failing_clause():
    ok = {"field": "gene", "op": "=", "value": "x"}
    with pytest.raises(ShapeError, match=r"where\[1\]"):
        compile_where([ok, {"field": "gene", "op": "~", "value": 1}])

@pytest.mark.parametrize("bad,position", [
    ("gene = 1", r"where: "),
    (["gene = 1"], r"where\[0\]"),
])
def test_malformed_where(bad, position):
    with pytest.raises(ShapeError, match=position):
        compile_where(bad)
