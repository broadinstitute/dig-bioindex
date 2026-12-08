"""
The MCP endpoint, /<portal>/mcp, for AI agents.

Each portal that opts in gets its own MCP server, built at startup, whose tools
are closures over that portal's context: no tool has to dig the portal out of
a request, and a portal without a metadata schema simply has no phenotype
tools. The tools themselves are thin. The work is in agent_tools; this layer
only bounds how many calls run at once, turns a caller's mistake into a tool
error the agent can act on, writes the result as compact JSON and logs one
line per call, since the access log alone would only ever show POST /mcp.

The transport is stateless and answers in plain JSON, with no session and no
event stream, so any task can serve any call and the portal and gzip
middleware, which do not handle long-lived streams well, see an ordinary
request.
"""
import decimal
import functools
import logging
import math
import time
from typing import Annotated

import anyio
import anyio.to_thread
import orjson
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import Field
from starlette.responses import JSONResponse

from ..lib import agent_tools
from ..lib.config import common_setting
from .agent_models import OrderBy, WhereClause, where_dicts

logger = logging.getLogger('bioindex.mcp')

# Sent to the client at initialize. Every word is in every session's context,
# so it says only what an agent cannot learn from the tool list.
INSTRUCTIONS = """\
BioIndex holds this portal's genetic data as indexes of records, each looked up by one or more keys.
Workflow: list_indexes to see the indexes and their key columns; describe_index for an index's fields \
and example keys; match_keys to discover valid key values; count to size a result; query to read \
records, with where to filter and order_by to rank.
Keys go in key-column order, one value per column. A locus key may be chr:start-end \
(e.g. 10:114700000-114800000) or a gene symbol (e.g. SLC30A8). Phenotype keys are short names \
such as T2D; find_phenotypes, where offered, looks them up.
Results are compact JSON; read the note, which says when a result is partial."""

BUSY = 'bioindex is busy; retry in a few seconds'
INTERNAL_ERROR = 'internal error; it has been logged'

# The MCP settings, by the name each is set under. The portals of a process
# share its gate, threads and memory, so they must agree on every one, though
# the tools go on reading them from their own portal's config.
PROCESS_SETTINGS = {
    'mcp_scan_bytes': 'BIOINDEX_MCP_SCAN_BYTES',
    'mcp_scan_seconds': 'BIOINDEX_MCP_SCAN_SECONDS',
    'mcp_max_string': 'BIOINDEX_MCP_MAX_STRING',
    'mcp_max_result_bytes': 'BIOINDEX_MCP_MAX_RESULT_BYTES',
    'mcp_concurrency': 'BIOINDEX_MCP_CONCURRENCY',
    'mcp_busy_wait_seconds': 'BIOINDEX_MCP_BUSY_WAIT_SECONDS',
}

# Every portal's app is served from the path the portal middleware leaves.
# Stateless JSON: see the module docstring. The rebinding guard is off because
# it only admits a localhost Host header, and real requests carry the portal's
# hostname; the data is public, and there is no session or cookie to steal.
HTTP_APP_OPTIONS = dict(
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)

Keys = Annotated[list[str], Field(description='values in key-column order; a locus may be chr:start-end or a gene symbol')]
Where = Annotated[list[WhereClause] | None, Field(description='filters that must all hold')]
Order = Annotated[OrderBy | None, Field(description='rank by one field, desc for largest first')]
QueryLimit = Annotated[int, Field(ge=1, le=agent_tools.MAX_LIMIT)]
MatchLimit = Annotated[int, Field(ge=1)]
DatasetLimit = Annotated[int, Field(ge=1, le=agent_tools.MAX_DATASETS)]


def _json_default(value):
    """
    The one type a tool result can hold that orjson does not write itself:
    DynamoDB hands back every number as a Decimal.
    """
    if isinstance(value, decimal.Decimal):
        if value.is_finite() and value == value.to_integral_value():
            return int(value)
        return float(value)

    raise TypeError(f'{type(value).__name__} is not JSON serializable')


def fit_preview(payload: dict, max_bytes: int) -> dict:
    """
    `payload` held to `max_bytes` serialized, by dropping the rows of its
    preview from the end and saying how many went in a preview_note.

    One with no preview rows has nothing to drop and is returned as it is,
    however big. If it is still over with no rows left, it is returned so,
    with an empty preview and the note: the rest is the url and the fields,
    which are not ours to cut. The payload given is never changed.
    """
    def size(value):
        return len(orjson.dumps(value, default=_json_default))

    rows = payload.get('preview')

    if size(payload) <= max_bytes or not rows:
        return payload

    def build(kept):
        return {**payload, 'preview': rows[:kept],
                'preview_note': f'{len(rows) - kept} preview rows dropped to fit the result limit'}

    # The most rows that fit, or none: a binary search, as render does, since
    # the payloads worth cutting are the ones far over. With the note on, each
    # row dropped makes the payload smaller (a row is at least two bytes with
    # its comma and the note grows by at most a digit), so the rows that fit
    # are a prefix.
    fits, over = 0, len(rows) - 1
    while fits < over:
        middle = (fits + over + 1) // 2
        if size(build(middle)) > max_bytes:
            over = middle - 1
        else:
            fits = middle

    return build(fits)


def _log(level, outcome, start, fields, result=None, exc_info=False):
    extra = dict(fields, outcome=outcome, latency_ms=round((time.monotonic() - start) * 1000))

    if isinstance(result, dict):
        if 'returned' in result:
            extra['rows'] = result['returned']
        if 'bytes_scanned' in result:
            extra['bytes_scanned'] = result['bytes_scanned']

        # an export payload is outcome ok whatever became of the export, so
        # what did is logged beside it, to follow one export through its calls
        if 'export_id' in result:
            extra['export_id'] = result['export_id']
            extra['result_status'] = result.get('status')

    logger.log(level, 'tool', exc_info=exc_info, extra=extra)


class Gate:
    """
    How many tool calls the process runs at once, and how many more may wait
    for a turn.

    A waiting call holds no worker thread, but it does hold its connection,
    and with it one of the requests uvicorn's limit_concurrency admits to the
    worker, which the portal pages need too. So only so many may wait, and a
    call past them is told at once that the server is busy. The count needs no
    lock: it only changes on the event loop, which is one thread.
    """

    def __init__(self, slots: int, max_waiting: int):
        self._slots = anyio.Semaphore(slots, max_value=slots)
        self.max_waiting = max_waiting
        self.waiting = 0

    def take_now(self) -> bool:
        """
        A free slot, taken without waiting; False if there is none.
        """
        try:
            self._slots.acquire_nowait()
        except anyio.WouldBlock:
            return False

        return True

    async def take(self, busy_wait: float) -> bool:
        """
        Wait up to `busy_wait` seconds for a slot; False if none came, or at
        once if as many calls as may wait already are.

        The wait is on the event loop, so a call over the cap holds none of the
        worker threads that the API's sync handlers also run on. A free slot is
        taken first without waiting, because a zero wait would cancel even that.
        """
        if self.take_now():
            return True

        if self.waiting >= self.max_waiting:
            return False

        # given back however the wait ends: a slot, the timeout, or the
        # caller going away, which cancels it
        self.waiting += 1

        try:
            with anyio.fail_after(busy_wait):
                await self._slots.acquire()
        except TimeoutError:
            return False
        finally:
            self.waiting -= 1

        return True

    def release(self):
        self._slots.release()


def _registrar(server, ctx, gate, busy_wait):
    """
    A decorator that registers a tool on `server`, wrapped so that it runs
    only with a slot of `gate`, and fails in a way that is safe to show. It
    returns the wrapper.
    """
    def register(fn):
        name = fn.__name__

        def run(kwargs, start, fields):
            # the blocking part: the database and S3 reads, and the encoding
            try:
                result = fn(**kwargs)
                encoded = orjson.dumps(result, default=_json_default)
            except agent_tools.ToolInputError as e:
                _log(logging.INFO, 'input_error', start, fields)
                raise ToolError(str(e)) from e
            except Exception as e:
                # the traceback is logged here, with the portal and the call,
                # and only here: the SDK takes a ToolError for an expected
                # failure, so it logs no second one. The agent learns only
                # that the call failed, never the exception's own text.
                _log(logging.ERROR, 'error', start, fields, exc_info=True)
                raise ToolError(INTERNAL_ERROR) from e

            # The last resort. Each tool holds its own result to the limit,
            # but one that still comes out over it would flood the agent's
            # context, so it is refused whole: a result cut here, where no
            # note can say what went, would read as complete.
            limit = ctx.config.mcp_max_result_bytes

            if len(encoded) > limit:
                _log(logging.INFO, 'refused', start, dict(fields, result_bytes=len(encoded)), result)
                raise ToolError(f'result is {len(encoded)} bytes, over the {limit} byte limit; narrow the call')

            _log(logging.INFO, 'ok', start, fields, result)
            return encoded.decode()

        # async, so that the SDK awaits it on the event loop rather than
        # starting a worker thread for it; wraps() keeps fn's typed signature
        # as the one the SDK builds the input schema from
        @functools.wraps(fn)
        async def call(**kwargs):
            start = time.monotonic()

            # the arguments that say what was read, but not a where body,
            # which can be long and says nothing about the cost
            fields = {'portal': ctx.name, 'tool': name}
            fields.update({k: kwargs[k] for k in ('index', 'keys') if k in kwargs})

            # wait a little for a slot rather than queue without limit; an
            # agent told it is busy can retry, a request left queuing just times out
            if not await gate.take(busy_wait):
                _log(logging.INFO, 'busy', start, fields)
                raise ToolError(BUSY)

            try:
                return await anyio.to_thread.run_sync(run, kwargs, start, fields)
            finally:
                gate.release()

        # text only: with structured output the SDK would also send the result
        # as structuredContent, the same payload twice in the agent's context
        server.add_tool(call, description=' '.join(fn.__doc__.split()), structured_output=False)
        return call

    return register


def build_portal_server(ctx, *, gate: Gate, busy_wait: float, export_service=None) -> MCPServer:
    """
    The MCP server for one portal. `gate` is shared by every portal in the
    process, since they share its threads, database pools and memory.
    """
    server = MCPServer(name=f'bioindex-{ctx.name}', instructions=INSTRUCTIONS)
    tool = _registrar(server, ctx, gate, busy_wait)

    @tool
    def list_indexes() -> dict:
        """
        List this portal's indexes: the key columns each takes, one list per number of keys, whether
        the last key is a locus, and whether it is built. Start here.
        """
        return agent_tools.list_indexes(ctx)

    @tool
    def describe_index(index: str) -> dict:
        """
        Describe one index: its record fields with a type and an example each, its key columns, how
        to write its locus, and some real keys. Read it before choosing fields, where or order_by.
        """
        return agent_tools.describe_index(ctx, index)

    @tool
    def match_keys(index: str, keys: Keys, limit: MatchLimit | None = None) -> dict:
        """
        List valid values for an index's next key column: give the keys so far, the last one a prefix
        ('_' matches anything). more=true means the page filled: raise limit (up to the portal's match
        limit) or narrow the prefix.
        """
        return agent_tools.match_keys(ctx, index, keys, limit=limit)

    @tool
    def count(index: str, keys: Keys) -> dict:
        """
        Estimate how many records a query for these keys would return and how many bytes it would
        read, without reading them. Use it before query on a key that may be big.
        """
        return agent_tools.count(ctx, index, keys)

    @tool
    def query(index: str, keys: Keys, fields: list[str] | None = None, where: Where = None,
              order_by: Order = None, limit: QueryLimit = 50) -> dict:
        """
        Read up to limit records of an index for these keys. Use count first on a key that may be big.
        where filters and order_by ranks within a scan budget; complete=false and the note say when
        the result covers only part of the data.
        """
        # unset fields stay out, so a clause missing its value is refused by
        # the shaping layer rather than read as a comparison with null
        return agent_tools.query_index(
            ctx, index, keys,
            fields=fields,
            where=where_dicts(where),
            order_by=order_by.model_dump(exclude_unset=True) if order_by is not None else None,
            limit=limit,
        )

    @tool
    def lookup_rsid(rsid: str) -> dict:
        """
        Map an rsID such as rs7903146 to the variant id that variant indexes are keyed by.
        """
        return agent_tools.lookup_rsid(ctx, rsid)

    # offered only where the portal opted in and the process has a store to put exports in
    if export_service is not None and ctx.config.exports_enabled:
        @tool
        def export(index: str, keys: Keys | None = None, fields: list[str] | None = None,
                   where: Where = None) -> dict:
            """
            Write every matching record, unshaped and unlimited, or the whole index when keys is omitted,
            as gzip JSON-lines, for results too big for query. pending: call export_status with the
            export_id in a minute. ready: gives a url and a load_hint. Read reason on busy, refused or failed.
            """
            payload = export_service.request(ctx, index, keys, fields, where_dicts(where))
            return fit_preview(payload, ctx.config.mcp_max_result_bytes)

        @tool
        def export_status(export_id: str) -> dict:
            """
            Report on an export by its export_id, with the same result export gives.
            """
            payload = export_service.status(ctx, export_id)
            return fit_preview(payload, ctx.config.mcp_max_result_bytes)

    # the phenotype and dataset tables live in the portal's metadata schema
    if ctx.portal is not None:
        @tool
        def find_phenotypes(text: str | None = None, group: str | None = None) -> dict:
            """
            Find phenotypes whose name or description contains every word of text, optionally within
            one disease group. Use it to find the phenotype names that indexes take as keys.
            """
            return agent_tools.find_phenotypes(ctx, text=text, group=group)

        @tool
        def list_datasets(group: str | None = None, text: str | None = None, phenotype: str | None = None,
                          limit: DatasetLimit = agent_tools.DEFAULT_DATASETS) -> dict:
            """
            List datasets. Optional filters, all of which must hold: group (a disease group), text (every
            word in the name or description), phenotype (an exact phenotype name the dataset has).
            more=true means more matched than limit: narrow the filters.
            """
            return agent_tools.list_datasets(ctx, group=group, text=text, phenotype=phenotype, limit=limit)

    return server


def process_settings(configs) -> dict:
    """
    The MCP settings the portals of `configs` share, by attribute, each read
    now so that a malformed value, one that is not a positive number, or one
    the portals disagree on fails startup rather than the first call.
    """
    settings = {}

    for attr, name in PROCESS_SETTINGS.items():
        try:
            value = common_setting(configs, attr)
        except (TypeError, ValueError) as e:
            raise RuntimeError(f'{name} is not a number: {e}') from e

        # a zero budget, gate or limit would refuse every call; a bool is an int
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < math.inf:
            raise RuntimeError(f'{name} must be a positive number; got {value!r}')

        settings[attr] = value

    return settings


def build_mcp_apps(contexts, export_service=None):
    """
    An MCP server and its ASGI app for every portal that opted in, by name.
    Nothing at all, not even the gate, when none did.
    """
    enabled = [ctx for ctx in contexts if ctx.config.mcp_enabled]

    if not enabled:
        return {}

    settings = process_settings([ctx.config for ctx in enabled])
    concurrency = settings['mcp_concurrency']
    busy_wait = settings['mcp_busy_wait_seconds']

    # one per process, made here inside the lifespan so it is the serving loop's
    gate = Gate(concurrency, max_waiting=concurrency)
    apps = {}

    for ctx in enabled:
        server = build_portal_server(ctx, gate=gate, busy_wait=busy_wait, export_service=export_service)
        apps[ctx.name] = (server, server.streamable_http_app(**HTTP_APP_OPTIONS))

    return apps


class McpDispatcher:
    """
    The ASGI app behind /mcp: hands the request to the MCP app of the portal
    the middleware resolved. `apps` is filled in at startup, which is after
    the route table is built, and emptied at shutdown.
    """

    def __init__(self):
        self.apps = {}

    async def __call__(self, scope, receive, send):
        # only HTTP is routed here; lifespan events never reach a route
        if scope['type'] != 'http':
            return

        ctx = scope.get('state', {}).get('portal_ctx')
        app = self.apps.get(ctx.name) if ctx is not None else None

        if app is None:
            detail = f"MCP is not enabled for portal '{ctx.name}'" if ctx is not None else 'MCP is not enabled here'
            await JSONResponse({'detail': detail}, status_code=404)(scope, receive, send)
            return

        await app(scope, receive, send)
