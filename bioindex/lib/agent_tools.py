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
import copy
import hashlib
import itertools
import threading
import types

import orjson

from . import aws, index, query, shape
from .auth import restricted_keywords
from .generation import index_generation
from .portal_meta import query_datasets, query_phenotypes

# What one query may ask for in a single call; export is how an agent gets more.
MAX_LIMIT = 500

# How many records describe_index reads to learn an index's fields, how long a
# string example may be, and how many keys it shows as examples.
SAMPLE_RECORDS = 200
EXAMPLE_MAX_STRING = 80
EXAMPLE_KEYS = 10

# How much of a list or object an example shows: its first few entries, to
# this depth, so that one wide or deep field cannot fill the description.
EXAMPLE_ITEMS = 3
EXAMPLE_DEPTH = 2

# How many phenotypes find_phenotypes returns; narrowing `text` is how to see more.
MAX_PHENOTYPES = 100

# How many datasets list_datasets returns at most, and how many it returns when
# not told; the filters are how to see the rest. Each shows at most this many
# of its phenotypes, so a dataset with hundreds cannot fill the page.
MAX_DATASETS = 200
DEFAULT_DATASETS = 50
DATASET_PHENOTYPES = 10

# The columns of a dataset that an agent picks one by. The rest are the
# portal's own bookkeeping (when it was added, whether it is new) or say
# nothing these do not.
DATASET_FIELDS = ("name", "description", "phenotypes", "ancestry", "ancestry_name", "tech", "subjects", "pmid")

# What describe_index worked out, by (portal, index, generation, restrictions):
# a new build changes the generation and a newly restricted keyword changes the
# restrictions, so a stale description is never served. Bounded so a
# long-lived server does not keep every generation an index has been through.
_DESCRIBE_CACHE: dict[tuple, dict] = {}
_DESCRIBE_CACHE_MAX = 256
_DESCRIBE_LOCK = threading.Lock()

# orjson yields exactly these types. Looked up by exact type so that a bool is
# not taken for the int it subclasses.
_JSON_TYPES = {
    bool: "boolean",
    int: "integer",
    float: "number",
    str: "string",
    dict: "object",
    list: "array",
    type(None): "null",
}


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


def restrictions_fingerprint(restricted) -> str:
    """
    A short name for a set of restricted keywords, the same however they were
    gathered, for keying anything worked out from what an anonymous reader
    could see: a keyword restricted without a rebuild changes it. None, which
    restricts nothing, is named as no keywords are.
    """
    # the values came from JSON, so they need not all be strings, and their
    # JSON is an order any mix of them has
    keywords = sorted([key, sorted(values, key=orjson.dumps)] for key, values in (restricted or {}).items())

    return hashlib.sha256(orjson.dumps(keywords)).hexdigest()[:16]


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

    # the reader skips a data file it cannot read and serves the rest, so the
    # rows can look whole when they are not
    missing = len(reader.missing_sources)
    partial = f"{missing} data file(s) could not be read; the result is missing their records" if missing else None

    return shape.render(
        selection,
        fields=fields,
        max_string=ctx.config.mcp_max_string,
        max_result_bytes=ctx.config.mcp_max_result_bytes,
        meta={"index": index, "keys": keys},
        partial=partial,
    )


def _variants(ctx, name):
    """
    Every index of that name, fewest keys first. Reloads once if the context
    has not heard of the name, which may have been added since startup.
    """
    if not any(known == name for known, _ in ctx.indexes):
        ctx.indexes = _load_indexes(ctx)

    found = sorted(((arity, i) for (known, arity), i in ctx.indexes.items() if known == name), key=lambda v: v[0])

    if not found:
        raise ToolInputError(f"unknown index '{name}'; call list_indexes")

    return [i for _, i in found]


def _example(value, depth=0):
    """
    A value cut down to show as an example. Strings, at any depth, keep their
    first EXAMPLE_MAX_STRING characters. Lists and objects keep their first
    EXAMPLE_ITEMS entries and say how many more there were, and below
    EXAMPLE_DEPTH they are only named, with their size.
    """
    if isinstance(value, str):
        return value[:EXAMPLE_MAX_STRING]

    if isinstance(value, list):
        if depth >= EXAMPLE_DEPTH:
            return f"…[{len(value)} items]"

        shown = [_example(item, depth + 1) for item in value[:EXAMPLE_ITEMS]]

        if len(value) > EXAMPLE_ITEMS:
            shown.append(f"…[+{len(value) - EXAMPLE_ITEMS} more]")

        return shown

    if isinstance(value, dict):
        if depth >= EXAMPLE_DEPTH:
            return f"…[{len(value)} keys]"

        entries = list(itertools.islice(value.items(), EXAMPLE_ITEMS))
        shown = {key: _example(item, depth + 1) for key, item in entries}

        if len(value) > EXAMPLE_ITEMS:
            shown["…"] = f"[+{len(value) - EXAMPLE_ITEMS} more keys]"

        return shown

    return value


def _field_summary(records):
    """
    For each field in the records, the JSON types it takes and its first value
    that is not null. A field is null only if it never has anything else, and
    a record without the field says nothing about it.
    """
    types_seen = {}
    examples = {}

    for record in records:
        if not isinstance(record, dict):
            continue

        for field, value in record.items():
            types_seen.setdefault(field, set()).add(_JSON_TYPES.get(type(value), type(value).__name__))

            if value is not None and field not in examples:
                examples[field] = _example(value)

    fields = {}

    for field, names in types_seen.items():
        names = names - {"null"} or names
        fields[field] = {"type": "|".join(sorted(names)), "example": examples.get(field)}

    return fields


def _sample_fields(ctx, found, restricted):
    """
    The fields of the first few records of an index, read as an anonymous
    reader would, from its first S3 object only.
    """
    reader = query.fetch_all(ctx.config, found, restricted=restricted, key_limit=1)

    try:
        return _field_summary(itertools.islice(reader.records, SAMPLE_RECORDS))
    finally:
        _close(reader)


def _example_keys(ctx, found):
    """
    A few real values of the index's first key. Nothing for an index that
    starts with a locus, which has no keys to list, and nothing when the query
    layer will not match: this is only a description, so it must not fail the
    call.
    """
    if not found.schema.key_columns:
        return []

    try:
        return query.match(ctx.config, ctx.engine, found, ["_"], limit=EXAMPLE_KEYS)
    except ValueError:
        return []


def _locus_format(variants):
    """
    How a caller writes the locus key, or None for an index without one.
    """
    for found in variants:
        schema = found.schema

        if not schema.has_locus:
            continue

        if schema.locus_is_template:
            return f"{schema.schema_columns[-1]} (template id)"

        return "chr:start-end, chr:pos, or a gene symbol"

    return None


def describe_index(ctx, index):
    """
    What an index holds, so an agent can query it with a sensible `where`: the
    key columns each key count takes, how a locus is written, the fields of its
    records with a type and an example each, and some real keys to try. Worked
    out from a sample of the data, and kept until the index is rebuilt or what
    an anonymous reader may see changes.
    """
    variants = _variants(ctx, index)
    built = next((v for v in variants if v.is_built), None)

    if built is None:
        raise ToolInputError(f"index '{index}' is not built")

    restricted = anonymous_restrictions(ctx)
    cache_key = (ctx.name, index, index_generation(ctx.engine, index), restrictions_fingerprint(restricted))

    with _DESCRIBE_LOCK:
        cached = _DESCRIBE_CACHE.get(cache_key)

    if cached is None:
        # no lock while reading: S3 and the database are slow, and two callers
        # that both miss just do the same work twice
        cached = {
            "index": index,
            "keys": [list(v.schema.schema_columns) for v in variants],
            "locus": any(v.schema.has_locus for v in variants),
            "locus_format": _locus_format(variants),
            "fields": _sample_fields(ctx, built, restricted),
            "example_keys": _example_keys(ctx, built),
        }

        with _DESCRIBE_LOCK:
            _DESCRIBE_CACHE[cache_key] = cached

            # dicts keep insertion order, so the first key is the oldest
            while len(_DESCRIBE_CACHE) > _DESCRIBE_CACHE_MAX:
                del _DESCRIBE_CACHE[next(iter(_DESCRIBE_CACHE))]

    # a copy, so a caller that edits what it was given cannot change what the
    # next one is told
    return copy.deepcopy(cached)


def _require_portal(ctx):
    """
    The portal database holds the metadata; not every portal has one.
    """
    if ctx.portal is None:
        raise ToolInputError("this portal has no phenotype metadata")

    return ctx.portal


def _has_every_word(entry, text):
    """
    Whether each word of `text` appears, in either case, in the entry's name
    or in its description. No word can span the two. No text matches all.
    """
    haystack = f"{entry['name'] or ''} {entry['description'] or ''}".lower()

    return all(word in haystack for word in (text or "").lower().split())


def find_phenotypes(ctx, text=None, group=None):
    """
    The portal's phenotypes, for one disease group or all of them. Each word
    of `text` must appear, in either case, in a phenotype's name or
    description. `more` says there were more matches than are shown.
    """
    portal = _require_portal(ctx)
    phenotypes, _ = query_phenotypes(portal, group)
    found = [p for p in phenotypes if _has_every_word(p, text)]

    return {"phenotypes": found[:MAX_PHENOTYPES], "more": len(found) > MAX_PHENOTYPES}


def _slim_dataset(dataset, max_string):
    """
    A dataset as an agent is shown it: the columns it picks one by, long
    strings clipped, and its first few phenotypes with a marker saying how
    many more it has.
    """
    slim = {field: shape._clip(dataset[field], max_string) for field in DATASET_FIELDS}
    phenotypes = dataset["phenotypes"]

    slim["phenotypes"] = [shape._clip(p, max_string) for p in phenotypes[:DATASET_PHENOTYPES]]

    if len(phenotypes) > DATASET_PHENOTYPES:
        slim["phenotypes"].append(f"…[+{len(phenotypes) - DATASET_PHENOTYPES} more]")

    return slim


def list_datasets(ctx, group=None, text=None, phenotype=None, limit=DEFAULT_DATASETS):
    """
    One page of the datasets with a phenotype in a disease group, or in the
    whole portal. Each word of `text` must appear, in either case, in a
    dataset's name or description, and `phenotype` must be the exact name of
    one of its phenotypes. `more` says there were more matches than are shown.
    """
    # the whole table can run to hundreds of KB, so a page is all one call gets
    if not 1 <= limit <= MAX_DATASETS:
        raise ToolInputError(f"limit must be between 1 and {MAX_DATASETS}")

    portal = _require_portal(ctx)
    datasets, _ = query_datasets(portal, group)

    found = [
        d for d in datasets
        if _has_every_word(d, text) and (not phenotype or phenotype in d["phenotypes"])
    ]

    return {
        "datasets": [_slim_dataset(d, ctx.config.mcp_max_string) for d in found[:limit]],
        "more": len(found) > limit,
    }
