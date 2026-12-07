"""
What an export is, and how the web tasks start one and follow it.

An export is named by everything that determines its bytes, so every web task,
and every repeat of a request, finds the same objects in the store. Creating
the spec exclusively is the claim: of all the requests that find no export, it
lets exactly one submit the job, and the rest follow that job.
"""
import dataclasses
import hashlib
import logging
import re
import time
from types import SimpleNamespace
from typing import Callable

import orjson

from . import query, shape
from .agent_tools import ToolInputError, _close, _input_errors, _load_indexes, resolve_index
from .config import common_setting
from .export_budget import ExportBudget, make_budget
from .export_runner import ExportRunner, make_runner
from .export_store import ExportStore, make_store
from .generation import index_generation

log = logging.getLogger(__name__)

# How long a claim may go without a job id before it is taken for one whose
# owner died between claiming the export and submitting its job. A submit
# takes seconds, so a live claim never gets near it. It is also how long a
# runner that has no record of a claim's job is given the benefit of the doubt:
# Batch can briefly miss a job it has only just accepted.
UNSTARTED_CLAIM_SECONDS = 60

# A listing knows only a compressed object's stored size; reading it costs the
# decompressed size, taken to be about this many times more.
COMPRESSION_RATIO = 4

LOAD_HINT = "pd.read_json(url, lines=True, compression='gzip')"

NOT_ENABLED = "exports are not enabled for this portal"
BAD_EXPORT_ID = "unknown export id format"
# a where clause filters what is written, not what is read, so suggesting one
# would send a caller round the same refusal again
SIZE_REFUSAL = ("export would read about {gib:.1f} GiB; the limit is {limit:.0f} GiB. "
                "Narrow the keys; a where clause filters rows but does not reduce the read")
DAILY_BUDGET_REFUSAL = "daily export budget reached; try again tomorrow (UTC)"
QUEUE_FULL = "the export queue is full; try again in a few minutes"
CLAIM_IN_FLIGHT = "another request is starting this export; retry shortly"
JOB_FAILED = "export failed"
JOB_LEFT_NO_RESULT = "the export job finished without a result; request it again"
NEVER_STARTED = "the export was never started; request it again"

# an id from a caller becomes part of a store key, so it must be exactly the
# shape export_id makes and can never carry a '/' or '..'
_EXPORT_ID = re.compile(r'[0-9a-f]{24}')

_GIB = 1024 ** 3

# Every setting the service is built from. A process has one service for all
# its portals, so each must agree across the portals that export.
_SETTINGS = (
    'export_store',
    'export_bucket',
    'export_prefix',
    'export_local_dir',
    'export_url_ttl',
    'export_runner',
    'export_job_queue',
    'export_job_definition',
    'export_max_bytes',
    'export_max_queued',
    'export_daily_bytes',
    'export_budget_table',
    'export_cf_domain',
    'export_cf_key_id',
    'export_cf_private_key_secret',
)


@dataclasses.dataclass(frozen=True)
class ExportSpec:
    """
    Everything that determines the bytes of an export. The id is derived from
    it, so identical requests share one cached file; the index generation is
    part of the identity so a rebuilt index never serves a stale export.

    keys, fields and where are None for "not restricted", which is a different
    export from an empty selection and must never share its id.
    """
    portal: str
    index: str
    arity: int
    keys: tuple[str, ...] | None
    fields: tuple[str, ...] | None
    where: tuple[dict, ...] | None
    generation: str
    format: str = 'jsonl.gz'

    @property
    def export_id(self) -> str:
        # hashed as a json list rather than a joined string so ("a,b",) and
        # ("a", "b") differ; sorted keys make a clause's field order irrelevant
        # while keys/where order, which the caller chose, stays significant
        identity = [self.portal, self.index, self.arity, self.keys, self.fields,
                    self.where, self.format, self.generation]
        digest = hashlib.sha256(orjson.dumps(identity, option=orjson.OPT_SORT_KEYS))
        return digest.hexdigest()[:24]

    def to_json(self) -> dict:
        return {
            'portal': self.portal,
            'index': self.index,
            'arity': self.arity,
            'keys': None if self.keys is None else list(self.keys),
            'fields': None if self.fields is None else list(self.fields),
            'where': None if self.where is None else [dict(clause) for clause in self.where],
            'generation': self.generation,
            'format': self.format,
        }

    @classmethod
    def from_json(cls, d: dict) -> 'ExportSpec':
        known = {f.name for f in dataclasses.fields(cls)}
        required = {f.name for f in dataclasses.fields(cls) if f.default is dataclasses.MISSING}
        if unknown := set(d) - known:
            raise ValueError(f"unknown export spec fields: {', '.join(sorted(unknown))}")
        if missing := required - set(d):
            raise ValueError(f"missing export spec fields: {', '.join(sorted(missing))}")

        # json has no tuples; restore them so the spec compares equal to the original
        def as_tuple(value):
            return None if value is None else tuple(value)

        values = dict(d)
        values['keys'] = as_tuple(d['keys'])
        values['fields'] = as_tuple(d['fields'])
        values['where'] = None if d['where'] is None else tuple(dict(clause) for clause in d['where'])
        return cls(**values)


@dataclasses.dataclass(frozen=True)
class ExportKeys:
    """
    Where one export lives in the store. Every object of an export shares a
    directory named by its id, so a request can find the spec, manifest or
    error of a job from the id alone.
    """
    prefix: str
    portal: str
    export_id: str

    @property
    def _base(self) -> str:
        return f"{self.prefix}/{self.portal}/{self.export_id}"

    @property
    def spec(self) -> str:
        return f"{self._base}/spec.json"

    @property
    def manifest(self) -> str:
        return f"{self._base}/manifest.json"

    @property
    def error(self) -> str:
        return f"{self._base}/error.json"

    def data(self, index: str) -> str:
        return f"{self._base}/{index}.jsonl.gz"


def estimate_read_bytes(reader, index) -> int:
    """
    How many bytes reading everything `reader` covers will take. A bounded
    source's offsets are exactly what is read; an unbounded one, from an S3
    listing, only knows its object's stored size, which for a compressed index
    is well short of what reading it decompresses.
    """
    if all(source.bounded for source in reader.sources):
        return reader.bytes_total

    return reader.bytes_total * (COMPRESSION_RATIO if index.compressed else 1)


@dataclasses.dataclass
class ExportService:
    """
    Starts exports and reports on them, for the HTTP routes and the MCP tools
    alike. It keeps nothing of its own: all it knows of an export is in the
    store and the runner, so any web task can answer for any export.

    Every payload has `export_id` and `status`. Errors from the store, runner
    and budget propagate, for the transport to map.
    """
    store: ExportStore
    runner: ExportRunner
    budget: ExportBudget
    prefix: str
    max_bytes: int
    max_queued: int
    url_ttl: int
    clock: Callable[[], float] = time.time

    def request(self, ctx, index: str, keys: list[str] | None, fields: list[str] | None,
                where: list[dict] | None) -> dict:
        """
        The export of every record a query for `keys` would match (the whole
        index when `keys` is None), filtered by `where` and projected to
        `fields`: ready if it exists, followed if it is under way, and
        otherwise started, unless a cap refuses it.
        """
        _require_exports(ctx)
        found, arity = _resolve(ctx, index, keys)

        with _input_errors():
            shape.compile_where(where)

        spec = ExportSpec(
            portal=ctx.name,
            index=index,
            arity=arity,
            keys=None if keys is None else tuple(keys),
            fields=None if fields is None else tuple(fields),
            where=None if where is None else tuple(dict(clause) for clause in where),
            generation=index_generation(ctx.engine, index),
        )
        export_id = spec.export_id
        paths = ExportKeys(self.prefix, ctx.name, export_id)

        manifest = self.store.read_json(paths.manifest)
        if manifest is not None:
            return self._ready(export_id, manifest)

        claim = self.store.read_json(paths.spec)
        if claim is not None:
            followed = self._follow(export_id, paths, claim)
            if followed is not None:
                return followed
            # the claim was abandoned before its job started, and is gone now

        estimate = _estimate(ctx, found, keys)
        if estimate > self.max_bytes:
            reason = SIZE_REFUSAL.format(gib=estimate / _GIB, limit=self.max_bytes / _GIB)
            return _refused(export_id, 'size', reason)

        if self.runner.queued_count(self.max_queued) > self.max_queued:
            return _busy(export_id, QUEUE_FULL)

        return self._start(spec, paths, estimate)

    def status(self, ctx, export_id: str) -> dict:
        """
        How the export with that id is doing. Asking never starts one: an id
        nothing is known of is `unknown`.
        """
        _require_exports(ctx)

        if not _EXPORT_ID.fullmatch(export_id):
            raise ToolInputError(BAD_EXPORT_ID)

        paths = ExportKeys(self.prefix, ctx.name, export_id)

        manifest = self.store.read_json(paths.manifest)
        if manifest is not None:
            return self._ready(export_id, manifest)

        claim = self.store.read_json(paths.spec)
        if claim is not None:
            return self._follow(export_id, paths, claim) or _failed(export_id, NEVER_STARTED)

        # a job that refuses its export writes why and drops the claim itself
        error = self.store.read_json(paths.error)
        if error is not None:
            return _failed(export_id, error.get('reason') or JOB_FAILED)

        return {'export_id': export_id, 'status': 'unknown'}

    def _start(self, spec, paths, estimate):
        """
        Claim the export and submit its job. Every way out that leaves no job
        running gives back the claim and whatever budget it took.
        """
        export_id = spec.export_id
        claim = {'spec': spec.to_json(), 'created_at': self.clock()}

        if not self.store.create_json_exclusive(paths.spec, claim):
            # another request claimed it since this one looked. Follow that
            # claim, once: one that is gone again already is not worth chasing.
            winner = self.store.read_json(paths.spec)
            followed = None if winner is None else self._follow(export_id, paths, winner)
            return _busy(export_id, CLAIM_IN_FLIGHT) if followed is None else followed

        try:
            # a failure recorded by an earlier attempt is not this one's
            self.store.delete(paths.error)
            reserved = self.budget.reserve(estimate)
        except Exception:
            self._back_out(paths, claim, reserved=0)
            raise

        if not reserved:
            self._drop_claim(paths, claim)
            return _refused(export_id, 'daily_budget', DAILY_BUDGET_REFUSAL)

        try:
            ref = self.runner.submit(self.store.uri(paths.spec), export_id)
        except Exception:
            self._back_out(paths, claim, reserved=estimate)
            raise

        self.store.write_json(paths.spec, {**claim, 'job_id': ref})
        return _pending(export_id)

    def _follow(self, export_id, paths, claim):
        """
        What a claim says of its export. None for a claim abandoned before its
        job was submitted, which is dropped here so the export can be claimed
        again.
        """
        ref = claim.get('job_id')
        young = self.clock() - claim['created_at'] < UNSTARTED_CLAIM_SECONDS

        if ref is None:
            if young:
                return _pending(export_id)

            self._drop_claim(paths, claim)
            return None

        state, reason = self.runner.status(ref)

        # a job the runner has not heard of yet is not taken for lost while its
        # claim is young: dropping it would submit the export a second time
        # and charge the budget for it twice
        if state == 'pending' or (state == 'unknown' and young):
            return _pending(export_id)

        if state == 'succeeded':
            # the job may have finished since the manifest was looked for
            manifest = self.store.read_json(paths.manifest)
            if manifest is not None:
                return self._ready(export_id, manifest)

            self._drop_claim(paths, claim)
            return _failed(export_id, JOB_LEFT_NO_RESULT)

        # failed, or lost: the job's own account of why beats the runner's.
        # Dropping the claim is what lets the next request try again.
        error = self.store.read_json(paths.error)
        reason = (error or {}).get('reason') or reason or JOB_FAILED
        self._drop_claim(paths, claim)
        return _failed(export_id, reason)

    def _drop_claim(self, paths, claim):
        """
        Delete the spec so the export can be claimed again, unless it is no
        longer `claim`. Another request may have dropped this claim and made
        its own since it was read, and that one is live.
        """
        if self.store.read_json(paths.spec) == claim:
            self.store.delete(paths.spec)

    def _back_out(self, paths, claim, reserved):
        """
        Give back a claim that will get no job, and the budget it reserved.
        This runs while another error is on its way to the caller, so its own
        failures are logged rather than raised in that error's place.
        """
        try:
            self._drop_claim(paths, claim)
        except Exception:
            log.exception('could not drop the export claim %s', paths.spec)

        if reserved:
            try:
                self.budget.release(reserved)
            except Exception:
                log.exception('could not give back %d bytes of the daily export budget', reserved)

    def _ready(self, export_id, manifest):
        url, expires = self.store.signed_url(manifest['data_key'], self.url_ttl)

        return {
            'export_id': export_id,
            'status': 'ready',
            'url': url,
            'url_expires_at': expires.strftime('%Y-%m-%dT%H:%M:%SZ'),
            'format': manifest['format'],
            'rows': manifest['rows'],
            'bytes': manifest['bytes'],
            'fields': manifest['fields'],
            'preview': manifest['preview'],
            'load_hint': LOAD_HINT,
        }


def _require_exports(ctx):
    if not ctx.config.exports_enabled:
        raise ToolInputError(NOT_ENABLED)


def _resolve(ctx, index, keys):
    """
    The built index an export reads, and how many keys it takes. An index name
    can take several key counts, each with its own objects; a whole-index
    export (no keys) reads the one taking the fewest, so that every request
    for the whole index agrees on it, and on the export's id.
    """
    if keys is not None:
        return resolve_index(ctx, index, len(keys)), len(keys)

    # a name not seen yet may be an index added since startup
    if not any(name == index for name, _ in ctx.indexes):
        ctx.indexes = _load_indexes(ctx)

    arities = [arity for name, arity in ctx.indexes if name == index]
    if not arities:
        raise ToolInputError(f"unknown index '{index}'; call list_indexes")

    arity = min(arities)
    return resolve_index(ctx, index, arity), arity


def _estimate(ctx, found, keys):
    """
    About how many bytes the export's job will read, worked out from the index
    alone: building a reader reads no records. Restrictions filter records but
    never change which bytes are read, so the reader is built without them.
    """
    with _input_errors():
        if keys is None:
            reader = query.fetch_all(ctx.config, found, restricted=None)
        else:
            reader = query.fetch(ctx.config, ctx.engine, found, keys, restricted=None)

    try:
        return estimate_read_bytes(reader, found)
    finally:
        _close(reader)


def _pending(export_id):
    return {'export_id': export_id, 'status': 'pending'}


def _busy(export_id, reason):
    return {'export_id': export_id, 'status': 'busy', 'reason': reason}


def _refused(export_id, refusal, reason):
    # `refusal` names the cap, so a transport can tell them apart without
    # reading the reason
    return {'export_id': export_id, 'status': 'refused', 'refusal': refusal, 'reason': reason}


def _failed(export_id, reason):
    return {'export_id': export_id, 'status': 'failed', 'reason': reason}


def build_export_service(contexts) -> ExportService | None:
    """
    The one export service a process's portals share, or None when none of
    them exports. Settings are read only from the portals that export, so one
    that does not cannot hold up startup with a value of its own.
    """
    enabled = [ctx for ctx in contexts if ctx.config.exports_enabled]
    if not enabled:
        return None

    configs = [ctx.config for ctx in enabled]
    settings = SimpleNamespace(**{attr: common_setting(configs, attr) for attr in _SETTINGS})

    store = make_store(settings)
    if store is None:
        log.warning('exports are enabled for %s but BIOINDEX_EXPORT_STORE is not set; no portal will offer exports',
                    ', '.join(ctx.name for ctx in enabled))
        return None

    return ExportService(
        store,
        make_runner(settings),
        make_budget(settings),
        settings.export_prefix,
        settings.export_max_bytes,
        settings.export_max_queued,
        settings.export_url_ttl,
    )
