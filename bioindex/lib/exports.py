"""
What an export is, and how the web tasks start one and follow it.

An export is named by everything that determines its bytes, so every web task,
and every repeat of a request, finds the same objects in the store. Creating
the spec exclusively is the claim: of all the requests that find no export, it
lets exactly one submit the job, and the rest follow that job.

The job is `bioindex export --spec <uri>`, run by the runner in a process of its
own. It takes its work from the spec file the claim left in the store, and
writes nothing outside that export's directory.
"""
import dataclasses
import datetime
import gzip
import hashlib
import logging
import math
import os
import re
import time
from types import SimpleNamespace
from typing import Callable

import orjson

from . import query, shape
from .agent_tools import (ToolInputError, _close, _input_errors, _load_indexes, anonymous_restrictions,
                          resolve_index, restrictions_fingerprint)
from .config import Config, common_setting
from .export_budget import ExportBudget, make_budget
from .export_runner import ExportRunner, make_runner
from .export_store import ExportStore, make_store
from .generation import index_generation
from .portal_loader import build_portal_context, load_portal_dicts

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
SIZE_REFUSAL = ("export would read {amount} {gib:.1f} GiB; the limit is {limit:.0f} GiB. "
                "Narrow the keys; a where clause filters rows but does not reduce the read")
DAILY_BUDGET_REFUSAL = "daily export budget reached; try again tomorrow (UTC)"
QUEUE_FULL = "the export queue is full; try again in a few minutes"
CLAIM_IN_FLIGHT = "another request is starting this export; retry shortly"
JOB_FAILED = "export failed"
JOB_LEFT_NO_RESULT = "the export job finished without a result; request it again"
NEVER_STARTED = "the export was never started; request it again"
INDEX_REBUILT = "index was rebuilt; request the export again"
RESTRICTIONS_CHANGED = "the portal's restrictions changed; request the export again"

# What the job's process exits with, which is all a runner can tell of it. A
# refusal is the job declining to run, not failing, and a retry would only
# decline again.
EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2
EXIT_REBUILT = 3

# how many rows the manifest shows an agent before it decides to download
PREVIEW_ROWS = 5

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
    part of the identity so a rebuilt index never serves a stale export, and
    the fingerprint of what an anonymous reader may not see is too, so a
    keyword restricted without a rebuild never serves a file made before it.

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
    restrictions: str
    format: str = 'jsonl.gz'

    @property
    def export_id(self) -> str:
        # hashed as a json list rather than a joined string so ("a,b",) and
        # ("a", "b") differ; sorted keys make a clause's field order irrelevant
        # while keys/where order, which the caller chose, stays significant
        identity = [self.portal, self.index, self.arity, self.keys, self.fields,
                    self.where, self.format, self.generation, self.restrictions]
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
            'restrictions': self.restrictions,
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
    Starts exports and reports on them, for the MCP tools. It keeps nothing of
    its own: all it knows of an export is in the store and the runner, so any
    web task can answer for any export.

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
        _check_where_values(where)

        # read once, so the spec and the check of any file found are made
        # against the same restrictions
        restrictions = _current_restrictions(ctx)
        spec = ExportSpec(
            portal=ctx.name,
            index=index,
            arity=arity,
            keys=None if keys is None else tuple(keys),
            fields=None if fields is None else tuple(fields),
            where=None if where is None else tuple(dict(clause) for clause in where),
            generation=index_generation(ctx.engine, index),
            restrictions=restrictions,
        )
        export_id = spec.export_id
        paths = ExportKeys(self.prefix, ctx.name, export_id)

        published = self._published(paths, restrictions)
        if published is not None:
            return published

        claim = self.store.read_json(paths.spec)
        if claim is not None:
            followed = self._follow(export_id, paths, claim, restrictions)
            if followed is not None:
                return followed
            # the claim was abandoned before its job started, and is gone now

        estimate, whole = _estimate(ctx, found, keys, self.max_bytes)
        if estimate > self.max_bytes:
            amount = 'about' if whole else 'more than'
            reason = SIZE_REFUSAL.format(amount=amount, gib=estimate / _GIB, limit=self.max_bytes / _GIB)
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

        # an id outlives the restrictions it was made under, so a file is
        # handed out by id only if it was made under the portal's current ones
        restrictions = _current_restrictions(ctx)

        published = self._published(paths, restrictions)
        if published is not None:
            return published

        claim = self.store.read_json(paths.spec)
        if claim is not None:
            return self._follow(export_id, paths, claim, restrictions) or _failed(export_id, NEVER_STARTED)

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
            followed = None if winner is None else self._follow(export_id, paths, winner, spec.restrictions)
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

    def _published(self, paths, restrictions):
        """
        The answer for an export whose manifest is there, ready or failed as
        `_ready` has it, or None when there is no manifest, or one made under
        `restrictions` whose data object is gone. Such a manifest can outlive
        its data (an object expired or deleted), and would then hand out a url
        to nothing. It is deleted, and with it the claim of the finished job
        that made it, so the export is as if it had never been made, and can
        be made again. A manifest made under other restrictions is never
        tidied, whether or not its data is there: it is answered as failed.
        """
        manifest = self.store.read_json(paths.manifest)
        if manifest is None:
            return None

        # only a manifest made under the current restrictions is tidied: any
        # other is answered as it stands, because it is left for the lifecycle
        # rule to remove and is good again if the restrictions are reverted
        if not _made_under(manifest, restrictions) or self.store.exists(manifest['data_key']):
            return self._ready(paths.export_id, manifest, restrictions)

        log.warning('export %s has a manifest but no data object; dropping it', paths.export_id)
        self.store.delete(paths.manifest)

        # a claim whose job is still at work is a request that found this
        # first and made the export again; any other is the old job's
        claim = self.store.read_json(paths.spec)
        if claim is not None and not self._running(claim):
            self._drop_claim(paths, claim)

        return None

    def _young(self, claim):
        return self.clock() - claim['created_at'] < UNSTARTED_CLAIM_SECONDS

    def _running(self, claim):
        """
        Whether a claim's job may still be at work: one the runner says is, or
        one too young to be given up on, as _follow judges it.
        """
        ref = claim.get('job_id')
        if ref is None:
            return self._young(claim)

        state, _ = self.runner.status(ref)
        return state == 'pending' or (state == 'unknown' and self._young(claim))

    def _follow(self, export_id, paths, claim, restrictions):
        """
        What a claim says of its export. None for a claim abandoned before its
        job was submitted, which is dropped here so the export can be claimed
        again.
        """
        ref = claim.get('job_id')
        young = self._young(claim)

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
                return self._ready(export_id, manifest, restrictions)

            return self._fail_claim(export_id, paths, claim, JOB_LEFT_NO_RESULT)

        # failed, or lost: the job's own account of why beats the runner's
        error = self.store.read_json(paths.error)
        if error is not None:
            self._drop_claim(paths, claim)
            return _failed(export_id, error.get('reason') or reason or JOB_FAILED)

        return self._fail_claim(export_id, paths, claim, reason or JOB_FAILED)

    def _fail_claim(self, export_id, paths, claim, reason):
        """
        Fail an export whose job wrote no account of why (killed, as an
        out-of-memory job is, or finished without a result), the way the job
        would have: write the reason down, then drop the claim, which is what
        lets the next request try again. Without the reason written, asking
        again would find no claim and nothing else, and say unknown.

        Written first, while the claim still stops a new one being made, so
        that the claim made after this one is dropped, which clears a stale
        reason, clears this one. (Two tasks failing the same claim at once can
        still leave a reason beside a newer claim; that claim still reads as
        pending, and its job overwrites or deletes the reason when it ends.)
        """
        self.store.write_json(paths.error, {'reason': reason})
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

    def _ready(self, export_id, manifest, restrictions):
        """
        The answer for a manifest: the export, signed url and preview and all,
        if it was made under `restrictions`, and failed if not. This is the one
        place a url or a row is handed out, so nothing is served from a file
        made under other restrictions, whichever way its manifest was found. It
        is only read: a refused file is left for the lifecycle rule to remove,
        and its claim and budget are not touched.
        """
        if not _made_under(manifest, restrictions):
            return _failed(export_id, RESTRICTIONS_CHANGED)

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


def _current_restrictions(ctx) -> str:
    """The fingerprint of what the portal hides from an anonymous reader now."""
    return restrictions_fingerprint(anonymous_restrictions(ctx))


def _made_under(manifest, restrictions) -> bool:
    """
    Whether a manifest says its file was made under `restrictions`. One that
    does not say, as a job that predates the field wrote none, cannot be shown
    to have been, and is taken not to have been. A `restrictions` that is not
    a fingerprint matches no manifest: one with no field reads as None, so a
    caller that lost the fingerprint, and passed None, would otherwise find
    every such manifest current.
    """
    return isinstance(restrictions, str) and manifest.get('restrictions') == restrictions


_INT64 = range(-2 ** 63, 2 ** 63)


def _unwritable(value):
    """
    Why a json value could not name an export, or None when it can. orjson,
    which writes the spec an id is hashed from, writes NaN and the infinities
    as null, so they would share an id with null and never compare equal to
    themselves on the way back; an int outside 64 bits it cannot write at all.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return f'{value!r} is not a finite number'
    if isinstance(value, int) and not isinstance(value, bool) and value not in _INT64:
        return f'{value} is outside the signed 64-bit range'

    inner = value.values() if isinstance(value, dict) else value if isinstance(value, (list, tuple)) else ()
    for item in inner:
        problem = _unwritable(item)
        if problem is not None:
            return problem
    return None


def _check_where_values(where):
    for i, clause in enumerate(where or []):
        problem = _unwritable(clause)
        if problem is not None:
            raise ToolInputError(f'where[{i}]: {problem}; an export cannot be asked for with it')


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


def _estimate(ctx, found, keys, max_bytes):
    """
    About how many bytes the export's job will read, worked out from the index
    alone: building a reader reads no records. Restrictions filter records but
    never change which bytes are read, so the reader is built without them.
    Also whether that is the whole of it: a whole-index estimate stops once
    it passes `max_bytes`, and is then only a floor.
    """
    if keys is None:
        return _whole_index_estimate(ctx.config, found, max_bytes)

    with _input_errors():
        reader = query.fetch(ctx.config, ctx.engine, found, keys, restricted=None)

    try:
        return estimate_read_bytes(reader, found), True
    finally:
        _close(reader)


def _whole_index_estimate(config, found, max_bytes):
    """
    What estimate_read_bytes would make of fetch_all's reader, whose sources
    are the index's data objects, each unbounded. fetch_all lists every object
    under the prefix first, and a refused export needs only enough of them to
    pass the cap, so here the listing is summed as it comes and stops there.
    """
    factor = COMPRESSION_RATIO if found.compressed else 1
    total = 0

    with _input_errors():
        for s3_object in query.list_objects(config.s3_bucket, config.s3_path(found.s3_prefix)):
            if query.is_data_object(s3_object):
                total += s3_object['Size'] * factor
                if total > max_bytes:
                    return total, False

    return total, True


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


def export_settings(configs) -> SimpleNamespace | None:
    """
    The export settings the portals that export agree on, or None when none of
    them exports. Settings are read only from those portals, so one that does
    not cannot hold up startup with a value of its own.
    """
    enabled = [config for config in configs if config.exports_enabled]
    if not enabled:
        return None

    return SimpleNamespace(**{attr: common_setting(enabled, attr) for attr in _SETTINGS})


def build_export_service(contexts) -> ExportService | None:
    """
    The one export service a process's portals share, or None when none of
    them exports. A portal that exports without MCP is refused with a
    ValueError.
    """
    enabled = [ctx for ctx in contexts if ctx.config.exports_enabled]

    # Exports are offered only through the MCP tools, so a portal that exports without MCP offers nothing.
    without_mcp = sorted(ctx.name for ctx in enabled if not ctx.config.mcp_enabled)
    if without_mcp:
        raise ValueError('BIOINDEX_EXPORTS_ENABLED requires BIOINDEX_MCP_ENABLED; '
                         'these portals export without MCP: ' + ', '.join(without_mcp))

    settings = export_settings(ctx.config for ctx in enabled)
    if settings is None:
        return None

    store = make_store(settings)
    if store is None:
        log.warning('exports are enabled for %s but BIOINDEX_EXPORT_STORE is not set; no portal will offer exports',
                    ', '.join(ctx.name for ctx in enabled))
        return None

    # An unset runner runs exports locally, which suits a local store on a
    # development box. Beside a shared store it would be a deployment that
    # forgot to name its runner, and its web tasks would run every export.
    if settings.export_store != 'local' and not settings.export_runner:
        raise ValueError('BIOINDEX_EXPORT_RUNNER must be set when BIOINDEX_EXPORT_STORE is s3 or cloudfront')

    return ExportService(
        store,
        make_runner(settings),
        make_budget(settings),
        settings.export_prefix,
        settings.export_max_bytes,
        settings.export_max_queued,
        settings.export_url_ttl,
    )


# --- the job ------------------------------------------------------------------

def _config_layout():
    """
    (config_dir, env) when the process is configured from a directory of
    portals, as a deployed server is, and None when it is configured from its
    own environment, as a local one is.
    """
    config_dir = os.environ.get('BIOINDEX_CONFIG_DIR')
    env = os.environ.get('BIOINDEX_ENV')

    return (config_dir, env) if config_dir and env else None


def job_configs() -> list[Config]:
    """
    The configs of every portal the process could be asked to export, built
    without connecting to any database: the job reads its settings from them
    before it can know which portal's spec it was given.
    """
    layout = _config_layout()
    if layout is None:
        return [Config()]

    return [Config.from_dict(portal['env']) for portal in load_portal_dicts(*layout)]


def load_job_context(portal: str):
    """
    Connect to the one portal an export is for, configured the way the server
    that claimed the export is.
    """
    layout = _config_layout()
    if layout is None:
        return build_portal_context(Config(), portal)

    config_dir, env = layout
    for entry in load_portal_dicts(config_dir, env):
        if entry['name'] == portal:
            return build_portal_context(Config.from_dict(entry['env']), portal)

    raise RuntimeError(f"portal '{portal}' is not defined for env '{env}' in '{config_dir}'")


def _open_reader(ctx, spec, found, restricted):
    # exports are always anonymous: a file is shared by everyone who asks for
    # the same export, so it can hold nothing a caller's identity would hide
    if spec.keys is None:
        return query.fetch_all(ctx.config, found, restricted=restricted)

    return query.fetch(ctx.config, ctx.engine, found, list(spec.keys), restricted=restricted)


def _project(record: dict, fields: tuple[str, ...] | None) -> dict:
    """
    The requested fields of a record that has them, in the order asked for. A
    field a record lacks is left out rather than written as null, which would
    say something the data does not.
    """
    if fields is None:
        return record

    return {name: record[name] for name in fields if name in record}


def run_export(spec: ExportSpec, ctx, store: ExportStore, prefix: str, restricted) -> dict:
    """
    Stream the export's records, less those `restricted` hides, into its data
    object, then write its manifest and return it. The manifest comes last,
    because it is what says the data object is there: a reader that finds one
    finds the other.
    """
    keys = ExportKeys(prefix, spec.portal, spec.export_id)
    data_key = keys.data(spec.index)

    found = resolve_index(ctx, spec.index, spec.arity)
    matches = shape.compile_where(None if spec.where is None else [dict(clause) for clause in spec.where])
    reader = _open_reader(ctx, spec, found, restricted)

    rows = 0
    fields: dict[str, None] = {}  # an ordered set: the rows' fields, in the order first seen
    preview = []

    try:
        # the writer publishes only if the block ends cleanly, so a failure
        # partway leaves no object, not a short one that looks whole. mtime is
        # pinned so a retry writes the same bytes as the attempt it replaces.
        with (store.open_writer(data_key) as writer,
              gzip.GzipFile(fileobj=writer, mode='wb', compresslevel=6, mtime=0) as out):
            for record in reader.records:
                if not matches(record):
                    continue

                row = _project(record, spec.fields)
                out.write(orjson.dumps(row) + b'\n')

                rows += 1
                fields.update(dict.fromkeys(row))
                if len(preview) < PREVIEW_ROWS:
                    preview.append(row)

            # a query serves what it could read, but this file is shared by id
            # and kept for days, so a short one must never be published. Inside
            # the block, so that raising discards the object.
            if reader.missing_sources:
                raise RuntimeError(f'{len(reader.missing_sources)} source(s) could not be read, '
                                   f'the first {reader.missing_sources[0]}; the export would be incomplete')
    finally:
        _close(reader)

    max_string = ctx.config.mcp_max_string
    manifest = {
        'export_id': spec.export_id,
        'status': 'ready',
        'index': spec.index,
        'keys': None if spec.keys is None else list(spec.keys),
        'format': spec.format,
        'rows': rows,
        'bytes': store.size(data_key),
        'fields': list(fields),
        # an agent reads this, so a long value is cut; the data file is never cut
        'preview': [{name: shape._clip(value, max_string) for name, value in row.items()} for row in preview],
        'generation': spec.generation,
        # _refusal has checked this against the restrictions the file was made
        # under; the service hands the file out only while they are still the
        # portal's, and can tell only by what is written here
        'restrictions': spec.restrictions,
        'created_at': datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'data_key': data_key,
    }
    store.write_json(keys.manifest, manifest)

    # A failure left by an earlier attempt, which Batch retries, is not this
    # one's. The export is published now, so not deleting it is not a reason
    # to fail the job: a manifest is read before an error, so it is never seen.
    try:
        store.delete(keys.error)
    except Exception:
        log.warning('export %s is published, but its stale %s was not deleted', spec.export_id, keys.error,
                    exc_info=True)

    return manifest


def _open_claim(spec_uri: str):
    """
    The settings, store, spec and keys of the export a job was started for, or
    None, after logging why it must not run. Nothing is written on the way to
    a None: until the spec is read and found where its own export lives, the
    job does not know that anything it wrote would be in the right place.
    """
    try:
        settings = export_settings(job_configs())
        if settings is None:
            log.error('exports are not enabled for any portal; not running %s', spec_uri)
            return None

        # a job moves objects and never signs a url, so it is not given the means to
        store = make_store(settings, signing=False)
        if store is None:
            log.error('BIOINDEX_EXPORT_STORE is not set; not running %s', spec_uri)
            return None

        key = store.key_from_uri(spec_uri)
        doc = store.read_json(key)
    except (ValueError, RuntimeError) as e:
        # which includes a spec file that is not json
        log.error('cannot run %s: %s', spec_uri, e)
        return None

    if doc is None:
        # the claim was dropped, so nobody is waiting on this export any more
        log.error('no export spec at %s; its claim was dropped', spec_uri)
        return None

    try:
        spec = ExportSpec.from_json(doc['spec'])
    except (KeyError, TypeError, ValueError) as e:
        log.error('%s is not an export spec: %r', spec_uri, e)
        return None

    # the portal and id in the spec name the directory the job writes to, so a
    # spec filed anywhere but there is not the spec of this export
    keys = ExportKeys(settings.export_prefix, spec.portal, spec.export_id)
    if key != keys.spec:
        log.error('%s holds the spec of export %s, which lives at %s; not running it',
                  spec_uri, spec.export_id, keys.spec)
        return None

    return settings, store, spec, keys


def _refusal(ctx, spec, restricted):
    """
    Why the job must not run this export, with the exit code that says so, or
    None when it may.
    """
    if not ctx.config.exports_enabled:
        return NOT_ENABLED, EXIT_REFUSED

    if index_generation(ctx.engine, spec.index) != spec.generation:
        return INDEX_REBUILT, EXIT_REBUILT

    # the file is shared under an id that names the restrictions it was asked
    # for, so it must not be made under any others
    if restrictions_fingerprint(restricted) != spec.restrictions:
        return RESTRICTIONS_CHANGED, EXIT_REBUILT

    return None


def _record_reason(store, keys, reason):
    """
    Leave the reason an export did not finish for the web side to read. The job
    is on its way out with an exit code that already says it did not finish, so
    a store that fails here is logged rather than raised over it.
    """
    try:
        store.write_json(keys.error, {'reason': reason})
    except Exception:
        log.exception('could not record why export %s did not finish', keys.export_id)


def run_export_job(spec_uri: str) -> int:
    """
    Run the export whose claim is at `spec_uri`, and return the process's exit
    code: 0 for a published export, 1 for a failure, 2 for an export this job
    must not run and 3 for one whose index was rebuilt since it was asked for.

    A refusal writes its reason and drops the claim, because no retry could do
    better. A failure writes only a reason that is safe to show, and keeps the
    claim: the runner retries it, and the web side reads the reason once the
    retries are spent.
    """
    claim = _open_claim(spec_uri)
    if claim is None:
        return EXIT_REFUSED

    settings, store, spec, keys = claim

    try:
        ctx = load_job_context(spec.portal)
        # read once, so the restrictions checked are the ones the file is made with
        restricted = anonymous_restrictions(ctx)
        refusal = _refusal(ctx, spec, restricted)
        if refusal is None:
            manifest = run_export(spec, ctx, store, settings.export_prefix, restricted)
            log.info('export %s published %d rows (%d bytes)', spec.export_id, manifest['rows'], manifest['bytes'])
            return EXIT_OK
    except Exception:
        log.exception('export %s failed', spec.export_id)
        _record_reason(store, keys, JOB_FAILED)
        return EXIT_FAILED

    reason, code = refusal
    log.error('export %s refused: %s', spec.export_id, reason)
    _record_reason(store, keys, reason)
    try:
        store.delete(keys.spec)
    except Exception:
        log.exception('could not drop the claim %s', keys.spec)

    return code
