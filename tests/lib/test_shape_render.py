import orjson

from bioindex.lib.shape import Selection, render


def sel(rows, complete=True, ordered=False, scanned=100, total=100):
    return Selection(rows=rows, matched_scanned=len(rows), complete=complete,
                     stop_reason=None if complete else "bytes",
                     bytes_scanned=scanned, bytes_total=total, ordered=ordered)


def size(result):
    return len(orjson.dumps(result))


def test_columnar_rows_and_field_union():
    out = render(sel([{"a": 1}, {"b": 2, "a": 3}]), fields=None, max_string=500, max_result_bytes=65536, meta={"index": "x"})
    assert out["fields"] == ["a", "b"] and out["rows"] == [[1, None], [3, 2]]
    assert out["index"] == "x" and out["note"] is None and "unknown_fields" not in out


def test_projection_reports_unknown_fields():
    out = render(sel([{"a": 1}]), fields=["a", "zz"], max_string=500, max_result_bytes=65536, meta={})
    assert out["rows"] == [[1, None]] and out["unknown_fields"] == ["zz"]


def test_projection_keeps_the_requested_order_and_drops_other_fields():
    out = render(sel([{"a": 1, "b": 2, "c": 3}]), fields=["c", "a"], max_string=500, max_result_bytes=65536, meta={})
    assert out["fields"] == ["c", "a"] and out["rows"] == [[3, 1]]
    assert "unknown_fields" not in out


def test_a_null_field_is_known():
    out = render(sel([{"a": None}]), fields=["a"], max_string=500, max_result_bytes=65536, meta={})
    assert out["rows"] == [[None]] and "unknown_fields" not in out


def test_result_reports_what_was_scanned():
    out = render(sel([{"a": 1}, {"a": 2}], complete=False, scanned=30, total=90), fields=None,
                 max_string=500, max_result_bytes=65536, meta={})
    assert out["returned"] == 2 and out["matched_scanned"] == 2 and out["complete"] is False
    assert out["bytes_scanned"] == 30 and out["bytes_total"] == 90


def test_truncates_by_characters():
    out = render(sel([{"s": "é" * 10}]), fields=None, max_string=4, max_result_bytes=65536, meta={})
    assert out["rows"][0][0] == "éééé…[+6 chars]"


def test_only_strings_longer_than_the_limit_are_truncated():
    row = {"exact": "abcd", "short": "ab", "n": 12345678, "nested": ["abcdefgh", {"k": "abcdefgh"}]}
    out = render(sel([row]), fields=None, max_string=4, max_result_bytes=65536, meta={})
    assert out["rows"] == [["abcd", "ab", 12345678, ["abcdefgh", {"k": "abcdefgh"}]]]


def test_budget_note_ordered():
    out = render(sel([{"a": 1}], complete=False, ordered=True, scanned=41, total=100),
                 fields=None, max_string=500, max_result_bytes=65536, meta={})
    assert out["note"] == "top 1 of the first 41% scanned; use export for the full result"


def test_budget_note_unordered():
    out = render(sel([{"a": 1}, {"a": 2}], complete=False, ordered=False, scanned=41, total=100),
                 fields=None, max_string=500, max_result_bytes=65536, meta={})
    assert out["note"] == "2 matches in the first 41% scanned; use export for the full result"


def test_no_note_when_complete():
    out = render(sel([{"a": 1}], complete=True, scanned=10, total=100),
                 fields=None, max_string=500, max_result_bytes=65536, meta={})
    assert out["note"] is None


def test_budget_percent_is_never_0_or_100_while_incomplete():
    def note(scanned, total):
        out = render(sel([{"a": 1}], complete=False, ordered=True, scanned=scanned, total=total),
                     fields=None, max_string=500, max_result_bytes=65536, meta={})
        return out["note"]

    assert note(1, 1000) == "top 1 of the first 1% scanned; use export for the full result"
    assert note(0, 1000) == "top 1 of the first 1% scanned; use export for the full result"
    assert note(999, 1000) == "top 1 of the first 99% scanned; use export for the full result"
    assert note(1000, 1000) == "top 1 of the first 99% scanned; use export for the full result"


def test_no_bytes_total_does_not_divide_by_zero():
    out = render(sel([{"a": 1}], complete=False, ordered=True, scanned=0, total=0),
                 fields=None, max_string=500, max_result_bytes=65536, meta={})
    assert out["note"] == "top 1 of the first 99% scanned; use export for the full result"

    out = render(sel([{"a": 1}], complete=True, scanned=0, total=0),
                 fields=None, max_string=500, max_result_bytes=65536, meta={})
    assert out["note"] is None


def test_result_keys_win_over_meta_keys():
    out = render(sel([{"a": 1}]), fields=None, max_string=500, max_result_bytes=65536,
                 meta={"rows": "meta", "returned": "meta", "index": "x"})
    assert out["rows"] == [[1]] and out["returned"] == 1 and out["index"] == "x"
    assert list(out)[:3] == ["rows", "returned", "index"]


def test_oversized_single_row_is_dropped_with_note():
    out = render(sel([{"s": "€" * 300}]), fields=None, max_string=1000, max_result_bytes=200, meta={})
    assert out["rows"] == [] and out["returned"] == 0
    assert "1 rows dropped to fit the 200 byte limit" in out["note"]


def test_rows_dropped_until_it_fits():
    rows = [{"s": "€" * 40} for _ in range(10)]
    out = render(sel(rows), fields=None, max_string=1000, max_result_bytes=1000, meta={})
    assert 0 < out["returned"] < 10 and len(orjson.dumps(out)) <= 1000


def test_drop_note_counts_what_was_dropped_and_follows_the_budget_note():
    rows = [{"s": "€" * 40} for _ in range(10)]
    out = render(sel(rows, complete=False, ordered=True, scanned=50, total=100),
                 fields=None, max_string=1000, max_result_bytes=1000, meta={})
    kept = out["returned"]
    assert 0 < kept < 10 and len(out["rows"]) == kept
    assert out["note"] == (f"top {kept} of the first 50% scanned; use export for the full result; "
                           f"{10 - kept} rows dropped to fit the 1000 byte limit; "
                           "request fewer fields or a lower limit")


def test_size_cap_includes_the_note_for_every_cap():
    # The note appears and grows only because rows were dropped, so a cap that
    # the rows alone fit under can still be broken by the note that comes with them.
    rows = [{"n": i} for i in range(30)]
    returned = []

    for cap in range(150, 700):
        out = render(sel(rows, complete=False, ordered=True, scanned=50, total=100),
                     fields=None, max_string=500, max_result_bytes=cap, meta={"index": "x"})
        assert out["returned"] == 0 or size(out) <= cap, cap
        returned.append(out["returned"])

    # a bigger cap never keeps fewer rows, and it ends up keeping them all
    assert returned == sorted(returned)
    assert returned[0] < returned[-1] == 30


def test_size_cap_includes_meta():
    rows = [{"a": 1}] * 50
    bare = render(sel(rows), fields=None, max_string=500, max_result_bytes=350, meta={})
    padded = render(sel(rows), fields=None, max_string=500, max_result_bytes=350, meta={"pad": "x" * 100})
    assert bare["returned"] == 50
    assert 0 < padded["returned"] < 50 and size(padded) <= 350


def test_zero_rows_still_over_the_cap_is_returned_as_is():
    out = render(sel([{"a": 1}, {"a": 2}]), fields=None, max_string=500, max_result_bytes=10, meta={"pad": "x" * 100})
    assert out["rows"] == [] and out["returned"] == 0
    assert out["fields"] == ["a"] and out["pad"] == "x" * 100
    assert "2 rows dropped to fit the 10 byte limit" in out["note"]
    assert size(out) > 10


def test_fields_are_known_before_any_row_is_dropped():
    out = render(sel([{"s": "€" * 300, "t": 1}]), fields=None, max_string=1000, max_result_bytes=100, meta={})
    assert out["rows"] == [] and out["fields"] == ["s", "t"]


def test_unknown_fields_are_known_before_any_row_is_dropped():
    out = render(sel([{"s": "€" * 300}]), fields=["s", "zz"], max_string=1000, max_result_bytes=100, meta={})
    assert out["rows"] == [] and out["fields"] == ["s", "zz"] and out["unknown_fields"] == ["zz"]


def test_no_rows_selected():
    out = render(sel([]), fields=None, max_string=500, max_result_bytes=65536, meta={})
    assert out["fields"] == [] and out["rows"] == [] and out["returned"] == 0 and out["note"] is None

    out = render(sel([]), fields=["a"], max_string=500, max_result_bytes=65536, meta={})
    assert out["fields"] == ["a"] and out["rows"] == [] and out["unknown_fields"] == ["a"]


def test_a_partial_reason_makes_the_result_incomplete_and_says_why():
    out = render(sel([{"a": 1}]), fields=None, max_string=500, max_result_bytes=65536, meta={},
                 partial="2 data file(s) could not be read; the result is missing their records")
    assert out["complete"] is False
    assert out["note"] == "2 data file(s) could not be read; the result is missing their records"


def test_a_partial_reason_follows_the_budget_note_and_counts_toward_the_cap():
    rows = [{"s": "€" * 40} for _ in range(10)]
    out = render(sel(rows, complete=False, ordered=True, scanned=50, total=100),
                 fields=None, max_string=1000, max_result_bytes=1000, meta={}, partial="a file was missing")
    kept = out["returned"]
    assert 0 < kept < 10 and size(out) <= 1000
    assert out["note"] == (f"top {kept} of the first 50% scanned; use export for the full result; "
                           "a file was missing; "
                           f"{10 - kept} rows dropped to fit the 1000 byte limit; "
                           "request fewer fields or a lower limit")
