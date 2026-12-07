"""
Shape bioindex records for AI agents, without any I/O.

Agents ask for what they want as plain data (JSON), never as code, so every
request here is validated up front and compiled into a closure. A request the
caller got wrong raises ShapeError with a message that is safe to show an agent.
"""
import dataclasses
import heapq
import operator
import time

import orjson

from typing import Any, Callable, TYPE_CHECKING

if TYPE_CHECKING:
    from .reader import RecordReader


class ShapeError(ValueError):
    """
    The caller's shaping request is invalid. The message says what to fix.
    """


OPS = ('=', '!=', '<', '<=', '>', '>=', 'in', 'contains', 'is_null', 'not_null')

_ORDERING = {
    '<': operator.lt,
    '<=': operator.le,
    '>': operator.gt,
    '>=': operator.ge,
}

# Distinguishes a field that is absent from one that is present but null.
_MISSING = object()


def _is_number(x: Any) -> bool:
    # bool is an int subclass, but "flag > 0" is never what an agent means.
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _compile_clause(clause: Any, where_position: str) -> Callable[[dict], bool]:
    """
    Validate one where clause and return a predicate over a record.
    """
    if not isinstance(clause, dict):
        raise ShapeError(f'{where_position}: must be an object with field, op and value')

    field = clause.get('field')
    if not isinstance(field, str) or not field:
        raise ShapeError(f'{where_position}: "field" must be a non-empty string')

    op = clause.get('op')
    if op not in OPS:
        raise ShapeError(f'{where_position}: unknown op {op!r}; expected one of {", ".join(OPS)}')

    if op == 'is_null':
        return lambda record: record.get(field) is None

    if op == 'not_null':
        return lambda record: record.get(field) is not None

    # is_null/not_null were handled above; every other op needs a value.
    if 'value' not in clause:
        raise ShapeError(f'{where_position}: op {op!r} needs a "value"')

    value = clause['value']

    if op == 'in' and not isinstance(value, list):
        raise ShapeError(f'{where_position}: op "in" needs "value" to be a list')

    # Everything below compares a field that must be present. A missing field
    # never matches, so "!=" doesn't select records that merely lack the field.
    def test(compare: Callable[[Any], bool]) -> Callable[[dict], bool]:
        def predicate(record: dict) -> bool:
            actual = record.get(field, _MISSING)
            return actual is not _MISSING and compare(actual)
        return predicate

    if op == '=':
        return test(lambda actual: actual == value)

    if op == '!=':
        return test(lambda actual: actual != value)

    if op == 'in':
        return test(lambda actual: actual in value)

    if op == 'contains':
        needle = str(value).lower()
        return test(lambda actual: isinstance(actual, str) and needle in actual.lower())

    # Ordering is only meaningful between two numbers or between two strings.
    # Anything else is simply not a match, so one stray record can't fail the query.
    order = _ORDERING[op]
    value_is_number = _is_number(value)
    value_is_string = isinstance(value, str)

    def ordered(actual: Any) -> bool:
        if value_is_number and _is_number(actual):
            return order(actual, value)
        if value_is_string and isinstance(actual, str):
            return order(actual, value)
        return False

    return test(ordered)


def compile_where(where: list[dict] | None) -> Callable[[dict], bool]:
    """
    Compile a list of {'field', 'op', 'value'} clauses into a record predicate.

    Clauses are ANDed; None or an empty list matches every record. `value` is
    ignored for is_null/not_null and must be a list for `in`. `contains` is a
    case-insensitive substring test on string fields only.
    """
    if where is None:
        where = []

    if not isinstance(where, list):
        raise ShapeError('where: must be a list of clauses')

    predicates = [_compile_clause(clause, f'where[{i}]') for i, clause in enumerate(where)]

    return lambda record: all(predicate(record) for predicate in predicates)


@dataclasses.dataclass
class Budget:
    """
    How much one query may read before it has to stop and report what it has.
    The clock is a parameter so a test can make time pass on demand.
    """
    max_bytes: int
    max_seconds: float
    clock: Callable[[], float] = time.monotonic


@dataclasses.dataclass
class Selection:
    """
    The rows chosen, and how much of the data they were chosen from.

    stop_reason is None when every record was read, 'limit' when the first
    `limit` records were taken without reading on, and 'bytes' or 'seconds'
    when the budget cut the read short. Only a budget stop is incomplete: the
    rows are then the best of what was scanned, not of everything.
    """
    rows: list[dict]
    matched_scanned: int
    complete: bool
    stop_reason: str | None
    bytes_scanned: int
    bytes_total: int
    ordered: bool


class _Reversed:
    """
    Wraps a value so that it compares the opposite way round.
    """
    __slots__ = ('value',)

    def __init__(self, value: Any):
        self.value = value

    def __eq__(self, other: Any) -> bool:
        return self.value == other.value

    def __lt__(self, other: '_Reversed') -> bool:
        return other.value < self.value


def _rank(value: Any, desc: bool, seq: int) -> tuple:
    """
    A key that sorts best-first. Numbers come first, then strings, then
    everything else (missing, null, booleans, nested values) in either
    direction, so a field of mixed types never raises. The sequence number
    comes last so records that tie keep the order the reader gave them.
    """
    if _is_number(value):
        return (0, -value if desc else value, seq)

    if isinstance(value, str):
        return (1, _Reversed(value) if desc else value, seq)

    return (2, 0, seq)


class _Worst:
    """
    A heap entry ordered so the worst-ranked record is the root: heapq is a
    min-heap, and the record to evict from a top-N is the one that ranks last.
    """
    __slots__ = ('rank', 'record')

    def __init__(self, rank: tuple, record: dict):
        self.rank = rank
        self.record = record

    def __lt__(self, other: '_Worst') -> bool:
        return other.rank < self.rank


class _FirstN:
    """
    The first `limit` records offered, in the order offered.
    """

    def __init__(self, limit: int):
        self._limit = limit
        self._rows: list[dict] = []

    def add(self, record: dict) -> None:
        if len(self._rows) < self._limit:
            self._rows.append(record)

    def rows(self) -> list[dict]:
        return self._rows


class _TopN:
    """
    The `limit` best records offered under an ordering, held in O(limit) memory
    however many are offered.
    """

    def __init__(self, limit: int, field: str, desc: bool):
        self._limit = limit
        self._field = field
        self._desc = desc
        self._seq = 0
        self._heap: list[_Worst] = []

    def add(self, record: dict) -> None:
        rank = _rank(record.get(self._field), self._desc, self._seq)
        self._seq += 1

        if len(self._heap) < self._limit:
            heapq.heappush(self._heap, _Worst(rank, record))

        # a later record never outranks an equal earlier one, as seq grows
        elif rank < self._heap[0].rank:
            heapq.heapreplace(self._heap, _Worst(rank, record))

    def rows(self) -> list[dict]:
        return [entry.record for entry in sorted(self._heap, key=lambda entry: entry.rank)]


def _collector(order_by: dict | None, limit: int) -> _FirstN | _TopN:
    if order_by is None:
        return _FirstN(limit)

    if not isinstance(order_by, dict):
        raise ShapeError('order_by: must be an object with a "field" and optionally "desc"')

    field = order_by.get('field')
    if not isinstance(field, str) or not field:
        raise ShapeError('order_by: "field" must be a non-empty string')

    desc = order_by.get('desc', False)
    if not isinstance(desc, bool):
        raise ShapeError('order_by: "desc" must be true or false')

    return _TopN(limit, field, desc)


class _BudgetWatch:
    """
    Tells whether a budget has run out. It is asked from two places, the reader
    after every line it consumes and select after every record it is handed,
    and reads the clock once per line however often it is asked about it.
    """

    def __init__(self, reader: 'RecordReader', budget: Budget):
        self._reader = reader
        self._budget = budget
        self._start = budget.clock()
        self._reason = None

        # nothing can be over budget before a line has been read
        self._looked_at = 0

    def over(self) -> str | None:
        """
        'bytes' or 'seconds' once the budget has run out, otherwise None.
        """
        if self._reader.bytes_read != self._looked_at:
            self._looked_at = self._reader.bytes_read
            self._reason = self._look()

        return self._reason

    def _look(self) -> str | None:
        if self._reader.bytes_read >= self._budget.max_bytes:
            return 'bytes'

        if self._budget.clock() - self._start >= self._budget.max_seconds:
            return 'seconds'

        return None


def select(reader: 'RecordReader', *, where: list[dict] | None = None, order_by: dict | None = None,
           limit: int, budget: Budget) -> Selection:
    """
    Choose up to `limit` of the reader's records that pass `where`, best first
    under `order_by` ({'field': str, 'desc': bool = False}), within `budget`.

    With neither `where` nor `order_by` the first `limit` records are the
    answer, so reading stops there. Anything else has to see every record to
    know what it left out, so it reads to the end or until the budget runs out,
    checking after every record. `limit` is at least 1; the caller bounds it.

    Lines the reader drops as restricted or filtered never reach the loop, so
    the reader is also told to stop itself when the budget runs out: otherwise
    a key that is mostly dropped would be scanned without any ceiling.
    """
    matches = compile_where(where)
    collector = _collector(order_by, limit)
    take_first = not where and order_by is None

    watch = _BudgetWatch(reader, budget)
    matched = 0
    stop_reason = None

    reader.set_stop_condition(lambda: watch.over() is not None)
    try:
        for record in reader.records:
            if matches(record):
                matched += 1
                collector.add(record)

            if take_first and matched >= limit:
                stop_reason = 'limit'
                break

            stop_reason = watch.over()
            if stop_reason:
                break
    finally:
        reader.set_stop_condition(None)

    # the records ran out before the data did: the reader stopped itself on a
    # line it dropped, so the budget is why
    if stop_reason is None and not reader.at_end:
        stop_reason = watch.over()

    # the budget can run out on the very last record, with nothing left unread
    if stop_reason in ('bytes', 'seconds') and reader.at_end:
        stop_reason = None

    return Selection(
        rows=collector.rows(),
        matched_scanned=matched,
        complete=stop_reason in (None, 'limit'),
        stop_reason=stop_reason,
        bytes_scanned=reader.bytes_read,
        bytes_total=reader.bytes_total,
        ordered=order_by is not None,
    )


def _clip(value: Any, max_string: int) -> Any:
    """
    Shorten a string value to `max_string` characters, saying how much was cut.
    Anything that is not a string, including a string nested in a list or an
    object, is returned as it is.
    """
    if isinstance(value, str) and len(value) > max_string:
        return f'{value[:max_string]}…[+{len(value) - max_string} chars]'

    return value


def _budget_note(selection: Selection, returned: int) -> str:
    """
    Say that the result comes from only the start of the data.
    """
    if selection.bytes_total:
        pct = round(100 * selection.bytes_scanned / selection.bytes_total)
    else:
        pct = 100

    # "first 0%" and "first 100%" would both be wrong for a read that was cut short
    pct = min(99, max(1, pct))

    if selection.ordered:
        return f'top {returned} of the first {pct}% scanned; use export for the full result'

    return f'{returned} matches in the first {pct}% scanned; use export for the full result'


def render(selection: Selection, *, fields: list[str] | None, max_string: int, max_result_bytes: int,
           meta: dict, partial: str | None = None) -> dict:
    """
    Turn a selection into a compact columnar dict for an agent: one list of
    column names and, per record, a list of values in that order.

    `fields` picks the columns; None means every field of the rows. Requested
    fields no row has are still columns, of nulls, and are listed in
    `unknown_fields` so a misspelling is noticed. Long strings are cut to
    `max_string` characters. `meta` comes first, so that the keys here win.

    `partial` is a reason the result is incomplete that the selection cannot
    know of, such as data the reader could not get at. It makes the result
    incomplete and goes in the note.

    The serialized result, note and all, is held to `max_result_bytes` by
    dropping rows from the end. If it is still over with no rows left, it is
    returned as it is: only the metadata and the note remain to be cut.
    """
    seen = dict.fromkeys(key for row in selection.rows for key in row)
    columns = list(seen) if fields is None else list(fields)
    unknown = [] if fields is None else [name for name in columns if name not in seen]

    table = [[_clip(row.get(name), max_string) for name in columns] for row in selection.rows]

    def build(returned: int) -> dict:
        dropped = len(table) - returned
        notes = []

        if not selection.complete:
            notes.append(_budget_note(selection, returned))

        if partial:
            notes.append(partial)

        if dropped:
            notes.append(f'{dropped} rows dropped to fit the {max_result_bytes} byte limit; '
                         'request fewer fields or a lower limit')

        result = {
            **meta,
            'fields': columns,
            'rows': table[:returned],
            'returned': returned,
            'complete': selection.complete and not partial,
            'matched_scanned': selection.matched_scanned,
            'bytes_scanned': selection.bytes_scanned,
            'bytes_total': selection.bytes_total,
            'note': '; '.join(notes) or None,
        }

        if unknown:
            result['unknown_fields'] = unknown

        return result

    def too_big(returned: int) -> bool:
        return len(orjson.dumps(build(returned))) > max_result_bytes

    if not too_big(len(table)):
        return build(len(table))

    # Find the most rows that fit, or none. Dropping one row at a time would
    # serialize a result that is already too big once per row, and the cap
    # exists for the results that are far too big. Below the full table, each
    # row dropped makes the result smaller (a row is at least two bytes and the
    # note grows by at most one), so the rows that fit are a prefix.
    fits, over = 0, len(table) - 1
    while fits < over:
        middle = (fits + over + 1) // 2
        if too_big(middle):
            over = middle - 1
        else:
            fits = middle

    return build(fits)
