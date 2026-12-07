"""
Shape bioindex records for AI agents, without any I/O.

Agents ask for what they want as plain data (JSON), never as code, so every
request here is validated up front and compiled into a closure. A request the
caller got wrong raises ShapeError with a message that is safe to show an agent.
"""
import operator

from typing import Any, Callable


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
