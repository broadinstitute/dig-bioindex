"""
What an AI agent can ask of one portal, as plain functions over its PortalContext.

Nothing here knows about HTTP or MCP: a transport wraps these and decides how a
failure is shown. That is why there are two kinds. A ToolInputError is the
caller's mistake, phrased so it is safe to show and tells the agent what to
change. Anything else (the database, S3) propagates untouched, for the
transport to mask rather than relay.

Agents are always anonymous. They send no access token, so they only ever see
public data, and `anonymous_restrictions` is how a caller says so to the
record filter.
"""
import contextlib
import types

from . import aws, index, query, shape
from .auth import restricted_keywords

# What one query may ask for in a single call; export is how an agent gets more.
MAX_LIMIT = 500


class ToolInputError(ValueError):
    """
    The caller asked for something that cannot be done. The message is safe to
    show to an agent and says what to change.
    """


# `restricted_keywords` reads a token from the request's headers or query
# string. Stand in a request that carries neither, so that whatever asks on an
# agent's behalf can never pick up one.
ANONYMOUS = types.SimpleNamespace(
    headers=types.MappingProxyType({}),
    query_params=types.MappingProxyType({}),
)


def anonymous_restrictions(ctx):
    """
    The keywords an anonymous reader may not see in this portal, or None for a
    portal that restricts nothing.
    """
    if ctx.portal is None:
        return None

    return restricted_keywords(ctx.portal, ANONYMOUS)


@contextlib.contextmanager
def _input_errors():
    """
    Report a ValueError from the query layer as the caller's mistake: it is how
    that layer refuses a bad key list, an unbuilt index or an unparseable locus.
    """
    try:
        yield
    except ValueError as e:
        raise ToolInputError(str(e)) from e


def _load_indexes(ctx):
    """
    Read every index in the portal's database, built or not, keyed the way
    `ctx.indexes` is. This is the same reload the HTTP routes do.
    """
    found = index.Index.list_indexes(ctx.engine, filter_built=False)
    return {(i.name, int(i.schema.arity)): i for i in found}


def resolve_index(ctx, index, arity):
    """
    The built index of that name taking `arity` keys.

    A name or arity the context has not seen may be an index added since
    startup, so it reloads once before giving up, as /query does.
    """
    if (index, arity) not in ctx.indexes:
        ctx.indexes = _load_indexes(ctx)

    found = ctx.indexes.get((index, arity))

    if found is None:
        arities = sorted(a for name, a in ctx.indexes if name == index)

        if not arities:
            raise ToolInputError(f"unknown index '{index}'; call list_indexes")

        # an index can take several key counts, so name every one of them
        counts = " or ".join(str(a) for a in arities)
        columns = " or ".join(",".join(ctx.indexes[(index, a)].schema.schema_columns) for a in arities)
        raise ToolInputError(f"index '{index}' takes {counts} keys ({columns}); got {arity}")

    # ask is_built, not built: an index that was never built can hold a zero date, which is truthy
    if not found.is_built:
        raise ToolInputError(f"index '{index}' is not built")

    return found


def list_indexes(ctx):
    """
    Every index in the portal, one entry per name, with the key columns each
    count of keys takes. Reads what the context holds; it does not go to the
    database.
    """
    by_name = {}

    for (name, _), found in sorted(ctx.indexes.items(), key=lambda item: item[0]):
        by_name.setdefault(name, []).append(found)

    return {
        "indexes": [
            {
                "index": name,
                "keys": [list(i.schema.schema_columns) for i in found],
                "locus": any(i.schema.has_locus for i in found),
                "built": all(i.is_built for i in found),
            }
            for name, found in by_name.items()
        ]
    }


def match_keys(ctx, index, keys, limit=None):
    """
    One page of the distinct values that complete the last key given, for an
    agent to discover what to query. `more` says the page filled, so there may
    be further matches a longer prefix would narrow down.
    """
    if limit is not None and limit < 1:
        raise ToolInputError("limit must be at least 1")

    found = resolve_index(ctx, index, len(keys))

    match_limit = ctx.config.match_limit
    page_size = match_limit if limit is None else min(match_limit, limit)

    with _input_errors():
        matches = query.match(ctx.config, ctx.engine, found, keys, None, page_size)

    return {"index": index, "keys": keys, "matches": matches, "more": len(matches) >= page_size}


def count(ctx, index, keys):
    """
    Roughly how many records a query would return, and how many bytes they
    span, without reading them all.
    """
    found = resolve_index(ctx, index, len(keys))

    # only building the reader can refuse the keys; once it exists, a ValueError
    # while sampling it is bad stored data, not something the caller can change
    with _input_errors():
        reader = query.fetch(ctx.config, ctx.engine, found, keys)

    return {
        "index": index,
        "keys": keys,
        "estimated_records": query.estimate_count(reader),
        "bytes_total": reader.bytes_total,
    }


def lookup_rsid(ctx, rsid):
    """
    The variant an rsID maps to.
    """
    variant = aws.look_up_var_id(rsid, ctx.config.variant_dynamodb_table)

    if variant is None:
        raise ToolInputError(f"unknown rsID '{rsid}'")

    return {"rsid": rsid, "variant": variant}


def _close(reader):
    """
    Close the reader's record generator, if it has one. Stopping early leaves
    it suspended, holding a bgzip subprocess or an S3 stream open until the
    garbage collector gets to it.
    """
    close = getattr(reader.records, "close", None)

    if close is not None:
        close()


def query_index(ctx, index, keys, fields=None, where=None, order_by=None, limit=50):
    """
    Up to `limit` of an index's records for `keys`, filtered by `where` and
    best first under `order_by`, rendered compactly. A read that has to go
    through every record is cut off by the scan budget, and the result then
    says it is the best of the start of the data only.
    """
    # everything the caller can get wrong without a database read comes first,
    # so a bad request costs nothing
    if not 1 <= limit <= MAX_LIMIT:
        raise ToolInputError(f"limit must be between 1 and {MAX_LIMIT}")

    found = resolve_index(ctx, index, len(keys))

    with _input_errors():
        shape.compile_where(where)

    restricted = anonymous_restrictions(ctx)

    with _input_errors():
        reader = query.fetch(ctx.config, ctx.engine, found, keys, restricted=restricted)

    budget = shape.Budget(ctx.config.mcp_scan_bytes, ctx.config.mcp_scan_seconds)

    try:
        # only the shape errors are the caller's: a ValueError raised while
        # reading is bad stored data, as it is in count
        try:
            selection = shape.select(reader, where=where, order_by=order_by, limit=limit, budget=budget)
        except shape.ShapeError as e:
            raise ToolInputError(str(e)) from e
    finally:
        _close(reader)

    return shape.render(
        selection,
        fields=fields,
        max_string=ctx.config.mcp_max_string,
        max_result_bytes=ctx.config.mcp_max_result_bytes,
        meta={"index": index, "keys": keys},
    )
