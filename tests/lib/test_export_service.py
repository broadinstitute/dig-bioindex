"""
The export service runs on every web task, and many tasks (and an agent's own
repeat calls) can ask for the same export at once. These pin that they all
share one file and one job: a request either finds the file, follows the job
already running, or claims the export and submits exactly one job; and that
every way out of a claim that does not end in a running job gives the claim
and the budget back, so an export is never stranded.
"""
import datetime
import inspect
import logging
import re
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import botocore.exceptions
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from bioindex.lib import agent_tools, export_store, exports
from bioindex.lib.agent_tools import ToolInputError, restrictions_fingerprint
from bioindex.lib.config import Config
from bioindex.lib.export_budget import LocalBudget
from bioindex.lib.export_runner import LocalRunner
from bioindex.lib.export_store import CloudFrontExportStore, LocalExportStore
from bioindex.lib.exports import (ExportKeys, ExportService, ExportSpec, build_export_service,
                                  estimate_read_bytes)
from bioindex.lib.index import ZERO_DATETIME, Index
from bioindex.lib.portal_context import PortalContext
from bioindex.lib.reader import RecordReader, RecordSource

BUILT = datetime.datetime(2026, 1, 1)
GENERATION = 'gen-1'
PREFIX = 'exports'
GIB = 1024 ** 3
MAX_BYTES = 2 * GIB
MAX_QUEUED = 2
URL_TTL = 600
SIZE = 1000
START = 1_000_000.0

SIZE_REASON = ("export would read about 3.0 GiB; the limit is 2 GiB. "
               "Narrow the keys; a where clause filters rows but does not reduce the read")


class Clock:
    """A settable epoch clock, so a claim can be made to go stale on demand."""

    def __init__(self, now=START):
        self.now = now

    def __call__(self):
        return self.now


class FakeRunner:
    """
    Records every submit and answers status from a table a test can script.
    `on_status` runs before a status is answered, to stand in for whatever
    another task does meanwhile.
    """

    def __init__(self):
        self.submitted = []
        self.states = {}
        self.queued = 0
        self.stop_at = []
        self.fail_submit = None
        self.on_status = None

    def submit(self, spec_uri, export_id):
        if self.fail_submit is not None:
            raise self.fail_submit
        ref = f'job-{len(self.submitted)}'
        self.submitted.append((spec_uri, export_id))
        self.states[ref] = ('pending', None)
        return ref

    def status(self, job_ref):
        if self.on_status is not None:
            self.on_status(job_ref)
        return self.states.get(job_ref, ('unknown', None))

    def queued_count(self, stop_at):
        self.stop_at.append(stop_at)
        return self.queued


def _indexes():
    return {
        ('gene-finder', 1): Index('gene-finder', 'GeneFinder', 'finder/', 'phenotype', BUILT, False),
        ('gene-finder', 2): Index('gene-finder', 'GeneFinder2', 'finder2/', 'phenotype,ancestry', BUILT, False),
        ('packed', 2): Index('packed', 'Packed2', 'packed2/', 'phenotype,ancestry', BUILT, True),
        ('pending-index', 1): Index('pending-index', 'Pending', 'pending/', 'gene', ZERO_DATETIME, False),
    }


def _reader(size, bounded=True):
    """
    A real RecordReader over one source of `size` bytes. Nothing is read until
    its records are, so it only ever stands for a size here.
    """
    sources = [RecordSource(key='k.json', start=0, end=size, bounded=bounded)]
    return RecordReader(SimpleNamespace(s3_bucket='b'), sources, SimpleNamespace(compressed=False))


@pytest.fixture
def db(monkeypatch):
    """The indexes the fake database holds, and how often it was read."""
    held = SimpleNamespace(indexes=_indexes(), reads=0)

    def list_indexes(engine, filter_built=False):
        held.reads += 1
        return list(held.indexes.values())

    monkeypatch.setattr(agent_tools.index.Index, 'list_indexes', list_indexes)
    return held


@pytest.fixture
def ctx(db, monkeypatch):
    monkeypatch.setattr(exports, 'index_generation', lambda engine, name: GENERATION)
    config = SimpleNamespace(exports_enabled=True, s3_bucket='bucket', s3_path=lambda prefix: f'root/{prefix}')
    return PortalContext(name='p', config=config, engine=MagicMock(), indexes=dict(db.indexes))


def _object(key, size):
    return {'Key': key, 'Size': size}


@pytest.fixture
def fetched(monkeypatch):
    """
    Stand in for every S3 read an estimate makes. query.fetch and
    query.fetch_all are recorded with the reader they were given, whose size
    and boundedness a test can set; query.list_objects is recorded and yields
    `objects` (by default one data object of `size`), counting how many it
    was asked for in `listed`.
    """
    held = SimpleNamespace(calls=[], readers=[], size=SIZE, bounded=True, raises=None, objects=None, listed=0)

    def answer(kind, args, kwargs):
        held.calls.append((kind, args, kwargs))
        if held.raises is not None:
            raise held.raises
        reader = _reader(held.size, held.bounded)
        held.readers.append(reader)
        return reader

    def list_objects(*args, **kwargs):
        held.calls.append(('list_objects', args, kwargs))
        objects = held.objects if held.objects is not None else [_object('k.json', held.size)]
        for obj in objects:
            held.listed += 1
            yield obj

    monkeypatch.setattr(exports.query, 'fetch', lambda *a, **kw: answer('fetch', a, kw))
    monkeypatch.setattr(exports.query, 'fetch_all', lambda *a, **kw: answer('fetch_all', a, kw))
    monkeypatch.setattr(exports.query, 'list_objects', list_objects)
    return held


@pytest.fixture
def store(tmp_path):
    return LocalExportStore(str(tmp_path / 'store'))


@pytest.fixture
def runner():
    return FakeRunner()


@pytest.fixture
def budget():
    return LocalBudget(100 * GIB)


@pytest.fixture
def clock():
    return Clock()


def _service(store, runner, budget, clock):
    return ExportService(store, runner, budget, PREFIX, MAX_BYTES, MAX_QUEUED, URL_TTL, clock=clock)


@pytest.fixture
def service(store, runner, budget, clock, fetched):
    return _service(store, runner, budget, clock)


def _spec(index='gene-finder', arity=1, keys=('T2D',), fields=None, where=None, restricted=None):
    return ExportSpec(portal='p', index=index, arity=arity, keys=keys, fields=fields, where=where,
                      generation=GENERATION, restrictions=restrictions_fingerprint(restricted))


def _keys(export_id):
    return ExportKeys(PREFIX, 'p', export_id)


def _request(service, ctx, index='gene-finder', keys=('T2D',), fields=None, where=None):
    return service.request(ctx, index, None if keys is None else list(keys), fields, where)


def _claim(store, spec, created_at, job_id=None):
    doc = {'spec': spec.to_json(), 'created_at': created_at}
    if job_id is not None:
        doc['job_id'] = job_id
    store.write_json(_keys(spec.export_id).spec, doc)
    return doc


def _publish(store, spec):
    """Write what a finished job leaves: the data object and its manifest."""
    keys = _keys(spec.export_id)
    data_key = keys.data(spec.index)
    with store.open_writer(data_key) as f:
        f.write(b'gzipped rows')
    manifest = {
        'export_id': spec.export_id, 'status': 'ready', 'index': spec.index, 'keys': list(spec.keys),
        'format': 'jsonl.gz', 'rows': 2, 'bytes': 12, 'fields': ['g', 'p'],
        'preview': [{'g': 'a', 'p': 0.5}, {'g': 'b', 'p': 0.01}], 'generation': GENERATION,
        'restrictions': spec.restrictions, 'created_at': START, 'data_key': data_key,
    }
    store.write_json(keys.manifest, manifest)
    return manifest


def _rewrite_manifest(store, spec, **changes):
    """
    Change what the manifest says, as one written by another version of the
    job would. A change of None leaves the field out.
    """
    key = _keys(spec.export_id).manifest
    manifest = store.read_json(key)
    for name, value in changes.items():
        if value is None:
            del manifest[name]
        else:
            manifest[name] = value
    store.write_json(key, manifest)


def _stored(tmp_path):
    """Every object in the store and what it holds, to show that nothing was touched."""
    root = tmp_path / 'store'
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob('*') if p.is_file()}


RESTRICTED = {'g': {'secret'}}


def _restrict(monkeypatch, restricted=RESTRICTED):
    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda c: restricted)


def _changed(spec):
    return {'export_id': spec.export_id, 'status': 'failed',
            'reason': "the portal's restrictions changed; request the export again"}


# --- claiming and following a job ---------------------------------------------

def test_first_request_submits_and_is_pending(service, ctx, store, runner, budget, clock):
    spec = _spec()
    keys = _keys(spec.export_id)

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'pending'}
    assert runner.submitted == [(store.uri(keys.spec), spec.export_id)]
    # an envelope, so the job can hand doc['spec'] to from_json, which refuses extra keys
    doc = store.read_json(keys.spec)
    assert doc == {'spec': spec.to_json(), 'created_at': clock.now, 'job_id': 'job-0'}
    assert ExportSpec.from_json(doc['spec']) == spec
    assert budget.used_today() == SIZE


def test_second_request_while_running_does_not_resubmit(service, ctx, runner, budget):
    first = _request(service, ctx)
    second = _request(service, ctx)

    assert second == first == {'export_id': _spec().export_id, 'status': 'pending'}
    assert len(runner.submitted) == 1
    assert budget.used_today() == SIZE


def test_second_service_instance_sees_pending(ctx, fetched, store, runner, clock, tmp_path):
    # two web tasks: separate services, one store directory, one Batch
    one = _service(store, runner, LocalBudget(100 * GIB), clock)
    other = _service(LocalExportStore(str(tmp_path / 'store')), runner, LocalBudget(100 * GIB), clock)

    assert _request(one, ctx)['status'] == 'pending'
    assert _request(other, ctx) == {'export_id': _spec().export_id, 'status': 'pending'}
    assert len(runner.submitted) == 1


def test_ready_returns_signed_url_and_manifest_fields(service, ctx, store, runner, fetched):
    spec = _spec()
    manifest = _publish(store, spec)

    before = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    out = _request(service, ctx)
    after = datetime.datetime.now(datetime.timezone.utc)

    url, _ = store.signed_url(manifest['data_key'], URL_TTL)
    expires_at = out.pop('url_expires_at')
    assert out == {
        'export_id': spec.export_id, 'status': 'ready', 'url': url, 'format': 'jsonl.gz',
        'rows': 2, 'bytes': 12, 'fields': ['g', 'p'], 'preview': manifest['preview'],
        'load_hint': "pd.read_json(url, lines=True, compression='gzip')",
    }
    assert re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ', expires_at)
    expires = datetime.datetime.strptime(expires_at, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=datetime.timezone.utc)
    assert before + datetime.timedelta(seconds=URL_TTL) <= expires <= after + datetime.timedelta(seconds=URL_TTL)
    # a finished export costs no size estimate and no job
    assert fetched.calls == [] and runner.submitted == []

    status = service.status(ctx, spec.export_id)
    assert status['status'] == 'ready' and status['url'] == url


# --- a manifest whose data is gone ----------------------------------------------

def _finished(service, ctx, store, runner):
    """
    An export that was requested and whose job succeeded and published, with
    its claim still there, as a finished job leaves it; then its data object
    goes, as an expired one does. Returns the spec.
    """
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)
    manifest = _publish(store, spec)
    assert _request(service, ctx)['status'] == 'ready'

    store.delete(manifest['data_key'])
    return spec


def test_a_manifest_without_its_data_is_made_again(service, ctx, store, runner):
    spec = _spec()
    store.delete(_publish(store, spec)['data_key'])

    out = _request(service, ctx)

    # never a url to nothing: the stale manifest goes and the export is claimed afresh
    assert out == {'export_id': spec.export_id, 'status': 'pending'}
    assert not store.exists(_keys(spec.export_id).manifest)
    assert runner.submitted == [(store.uri(_keys(spec.export_id).spec), spec.export_id)]


def test_a_manifest_without_its_data_drops_the_finished_claim_and_resubmits(service, ctx, store, runner):
    spec = _finished(service, ctx, store, runner)

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'pending'}
    assert len(runner.submitted) == 2
    assert store.read_json(_keys(spec.export_id).spec)['job_id'] == 'job-1'
    assert not store.exists(_keys(spec.export_id).manifest)


def test_a_manifest_without_its_data_leaves_a_claim_that_is_still_running(service, ctx, store, runner, clock):
    # another request saw the same stale manifest first and already claimed the export again
    spec = _spec()
    store.delete(_publish(store, spec)['data_key'])
    claim = _claim(store, spec, created_at=clock.now, job_id='job-9')
    runner.states['job-9'] = ('pending', None)

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'pending'}
    assert runner.submitted == []
    assert store.read_json(_keys(spec.export_id).spec) == claim


def test_status_of_a_manifest_without_its_data_is_unknown(service, ctx, store):
    spec = _spec()
    store.delete(_publish(store, spec)['data_key'])

    assert service.status(ctx, spec.export_id) == {'export_id': spec.export_id, 'status': 'unknown'}
    assert not store.exists(_keys(spec.export_id).manifest)


def test_status_of_a_finished_export_whose_data_is_gone_is_unknown(service, ctx, store, runner):
    spec = _finished(service, ctx, store, runner)

    assert service.status(ctx, spec.export_id) == {'export_id': spec.export_id, 'status': 'unknown'}
    assert not store.exists(_keys(spec.export_id).spec)
    assert not store.exists(_keys(spec.export_id).manifest)
    assert len(runner.submitted) == 1


def test_failed_job_deletes_spec_then_resubmits(service, ctx, store, runner):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('failed', 'exit 1')

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'failed', 'reason': 'exit 1'}
    assert not store.exists(_keys(spec.export_id).spec)

    assert _request(service, ctx)['status'] == 'pending'
    assert len(runner.submitted) == 2
    assert store.read_json(_keys(spec.export_id).spec)['job_id'] == 'job-1'


@pytest.mark.parametrize('state, runner_reason, error_file, expected', [
    ('failed', 'exit 3', {'reason': 'index was rebuilt; request the export again'},
     'index was rebuilt; request the export again'),
    ('failed', 'exit 1', None, 'exit 1'),
    ('unknown', 'unexpected Batch status ZOMBIE', None, 'unexpected Batch status ZOMBIE'),
    ('unknown', None, None, 'export failed'),
    ('failed', None, None, 'export failed'),
])
def test_failed_reason_prefers_the_error_file(service, ctx, store, runner, clock, state, runner_reason,
                                             error_file, expected):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = (state, runner_reason)
    if error_file is not None:
        store.write_json(_keys(spec.export_id).error, error_file)
    # an unknown job is only taken for lost once its claim is past the grace
    if state == 'unknown':
        clock.now += 60

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'failed', 'reason': expected}
    assert not store.exists(_keys(spec.export_id).spec)


def test_request_waits_out_a_young_unknown_job(service, ctx, store, runner, clock):
    # Batch can briefly miss a job it has only just accepted
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('unknown', None)

    clock.now = START + 59.9
    assert _request(service, ctx) == {'export_id': spec.export_id, 'status': 'pending'}
    assert store.read_json(_keys(spec.export_id).spec)['job_id'] == 'job-0'
    assert len(runner.submitted) == 1

    clock.now = START + 60
    assert _request(service, ctx) == {'export_id': spec.export_id, 'status': 'failed', 'reason': 'export failed'}
    assert not store.exists(_keys(spec.export_id).spec)
    assert len(runner.submitted) == 1


def test_status_waits_out_a_young_unknown_job(service, ctx, store, runner, clock):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('unknown', None)

    clock.now = START + 59.9
    assert service.status(ctx, spec.export_id) == {'export_id': spec.export_id, 'status': 'pending'}
    assert store.read_json(_keys(spec.export_id).spec)['job_id'] == 'job-0'

    clock.now = START + 60
    assert service.status(ctx, spec.export_id) == {
        'export_id': spec.export_id, 'status': 'failed', 'reason': 'export failed'}
    assert not store.exists(_keys(spec.export_id).spec)
    assert len(runner.submitted) == 1


def test_a_young_failed_job_is_still_failed(service, ctx, store, runner):
    # the grace is for a job the runner has no record of, not one it says failed
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('failed', 'exit 1')

    assert service.status(ctx, spec.export_id)['status'] == 'failed'
    assert not store.exists(_keys(spec.export_id).spec)


def test_failed_job_does_not_delete_a_newer_claim(service, ctx, store, runner, clock):
    # another task saw the failure first, dropped the claim and claimed it
    # again while this one was still asking the runner
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('failed', 'exit 1')
    newer = {'spec': spec.to_json(), 'created_at': clock.now + 5, 'job_id': 'job-9'}
    runner.on_status = lambda ref: store.write_json(_keys(spec.export_id).spec, newer)

    out = _request(service, ctx)

    assert out['status'] == 'failed'
    assert store.read_json(_keys(spec.export_id).spec) == newer


def test_succeeded_job_whose_manifest_appeared_meanwhile_is_ready(service, ctx, store, runner):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)
    # the job finishes between the manifest check and the runner's answer
    runner.on_status = lambda ref: _publish(store, spec)

    out = _request(service, ctx)

    assert out['status'] == 'ready'
    assert len(runner.submitted) == 1


def test_succeeded_job_without_a_manifest_fails_and_drops_the_claim(service, ctx, store, runner):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'failed',
                   'reason': 'the export job finished without a result; request it again'}
    assert not store.exists(_keys(spec.export_id).spec)
    assert _request(service, ctx)['status'] == 'pending'
    assert len(runner.submitted) == 2


def test_stale_spec_without_job_id_is_retried(service, ctx, store, runner, clock):
    spec = _spec()
    _claim(store, spec, created_at=clock.now)

    # a claim that may still be on its way to a submit is waited on
    clock.now += 59.9
    assert _request(service, ctx) == {'export_id': spec.export_id, 'status': 'pending'}
    assert runner.submitted == []

    # its owner died between claiming and submitting
    clock.now = START + 61
    assert _request(service, ctx) == {'export_id': spec.export_id, 'status': 'pending'}
    assert len(runner.submitted) == 1
    doc = store.read_json(_keys(spec.export_id).spec)
    assert doc['job_id'] == 'job-0' and doc['created_at'] == START + 61


def test_status_of_a_stale_spec_without_job_id_fails(service, ctx, store, runner, clock):
    spec = _spec()
    _claim(store, spec, created_at=clock.now)

    assert service.status(ctx, spec.export_id) == {'export_id': spec.export_id, 'status': 'pending'}

    clock.now += 61
    assert service.status(ctx, spec.export_id) == {
        'export_id': spec.export_id, 'status': 'failed', 'reason': 'the export was never started; request it again'}
    assert not store.exists(_keys(spec.export_id).spec)
    assert service.status(ctx, spec.export_id) == {'export_id': spec.export_id, 'status': 'unknown'}
    assert runner.submitted == []


# --- the caps -----------------------------------------------------------------

def test_refuses_over_max_bytes_with_size(service, ctx, store, runner, budget, fetched):
    fetched.size = 3 * GIB + 1

    out = _request(service, ctx)

    assert out == {'export_id': _spec().export_id, 'status': 'refused', 'refusal': 'size', 'reason': SIZE_REASON}
    assert not store.exists(_keys(_spec().export_id).spec)
    assert runner.submitted == [] and budget.used_today() == 0


def test_exactly_max_bytes_is_accepted(service, ctx, runner, fetched):
    fetched.size = MAX_BYTES

    assert _request(service, ctx)['status'] == 'pending'
    assert len(runner.submitted) == 1


def test_busy_when_queue_full(service, ctx, store, runner, budget):
    runner.queued = MAX_QUEUED + 1

    out = _request(service, ctx)

    assert out == {'export_id': _spec().export_id, 'status': 'busy',
                   'reason': 'the export queue is full; try again in a few minutes'}
    assert runner.stop_at == [MAX_QUEUED]
    assert not store.exists(_keys(_spec().export_id).spec)
    assert runner.submitted == [] and budget.used_today() == 0

    # a queue holding exactly the cap still takes one more
    runner.queued = MAX_QUEUED
    assert _request(service, ctx)['status'] == 'pending'


def test_budget_refusal_deletes_spec(ctx, fetched, store, runner, clock):
    service = _service(store, runner, LocalBudget(SIZE - 1), clock)

    out = _request(service, ctx)

    assert out == {'export_id': _spec().export_id, 'status': 'refused', 'refusal': 'daily_budget',
                   'reason': 'daily export budget reached; try again tomorrow (UTC)'}
    assert not store.exists(_keys(_spec().export_id).spec)
    assert runner.submitted == []


def test_submit_failure_releases_budget(service, ctx, store, runner, budget):
    boom = RuntimeError('batch is down')
    runner.fail_submit = boom

    with pytest.raises(RuntimeError) as raised:
        _request(service, ctx)

    assert raised.value is boom
    assert not store.exists(_keys(_spec().export_id).spec)
    assert budget.used_today() == 0

    runner.fail_submit = None
    assert _request(service, ctx)['status'] == 'pending'
    assert budget.used_today() == SIZE


class _BudgetThatCannotRelease(LocalBudget):
    def release(self, n):
        raise botocore.exceptions.ClientError(
            {'Error': {'Code': 'ProvisionedThroughputExceededException', 'Message': 'slow down'}}, 'UpdateItem')


def test_submit_failure_reraises_the_submit_error_when_release_fails(ctx, fetched, store, runner, clock, caplog):
    boom = RuntimeError('batch is down')
    runner.fail_submit = boom
    service = _service(store, runner, _BudgetThatCannotRelease(100 * GIB), clock)

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        with pytest.raises(RuntimeError) as raised:
            _request(service, ctx)

    assert raised.value is boom
    assert not store.exists(_keys(_spec().export_id).spec)
    logged, = [r for r in caplog.records if r.name == 'bioindex.lib.exports']
    assert logged.levelno == logging.ERROR
    assert isinstance(logged.exc_info[1], botocore.exceptions.ClientError)


class _BudgetThatCannotReserve(LocalBudget):
    def reserve(self, n):
        raise botocore.exceptions.ClientError(
            {'Error': {'Code': 'ResourceNotFoundException', 'Message': 'no table'}}, 'UpdateItem')


def test_budget_error_drops_the_claim(ctx, fetched, store, runner, clock):
    service = _service(store, runner, _BudgetThatCannotReserve(100 * GIB), clock)

    with pytest.raises(botocore.exceptions.ClientError):
        _request(service, ctx)

    # not left to look like a job starting until the claim goes stale
    assert not store.exists(_keys(_spec().export_id).spec)
    assert runner.submitted == []


def test_winning_claim_clears_a_stale_error_file(service, ctx, store):
    spec = _spec()
    store.write_json(_keys(spec.export_id).error, {'reason': 'export failed'})

    assert _request(service, ctx)['status'] == 'pending'

    assert not store.exists(_keys(spec.export_id).error)
    assert service.status(ctx, spec.export_id)['status'] == 'pending'


# --- races --------------------------------------------------------------------

class _RacingStore(LocalExportStore):
    """
    A store where another request claims the export first: just before this
    request's exclusive create, `winner` (if any) is written in its place.
    """

    def __init__(self, root, winner):
        super().__init__(root)
        self.winner = winner
        self.creates = 0

    def create_json_exclusive(self, key, obj):
        self.creates += 1
        if self.winner is not None:
            self.write_json(key, self.winner)
        return False


def test_lost_create_race_reads_winner(ctx, fetched, runner, budget, clock, tmp_path):
    spec = _spec()
    winner = {'spec': spec.to_json(), 'created_at': clock.now, 'job_id': 'winner-job'}
    store = _RacingStore(str(tmp_path / 'store'), winner)
    runner.states['winner-job'] = ('pending', None)
    service = _service(store, runner, budget, clock)

    out = _request(service, ctx)

    assert out == {'export_id': spec.export_id, 'status': 'pending'}
    assert runner.submitted == [] and budget.used_today() == 0
    assert store.read_json(_keys(spec.export_id).spec) == winner


def _race_to_a_finished_job(runner, budget, clock, tmp_path, keyless=False):
    """
    A service whose request loses the claim to a request whose job has already
    succeeded. The manifest is not there for the request's own look, only once
    the winner's job is asked about, as it is when the job finishes meanwhile.
    Returns the spec, the service, the store, and a list that gets what the
    store held once the manifest was there.
    """
    spec = _spec()
    winner = {'spec': spec.to_json(), 'created_at': clock.now, 'job_id': 'winner-job'}
    store = _RacingStore(str(tmp_path / 'store'), winner)
    runner.states['winner-job'] = ('succeeded', None)
    held = []

    def finish(ref):
        _publish(store, spec)
        if keyless:
            _rewrite_manifest(store, spec, restrictions=None)
        held.append(_stored(tmp_path))

    runner.on_status = finish
    return spec, _service(store, runner, budget, clock), store, held


def test_lost_create_race_to_a_finished_job_serves_what_was_made_under_the_current_restrictions(
        ctx, fetched, runner, budget, clock, tmp_path):
    spec, service, store, held = _race_to_a_finished_job(runner, budget, clock, tmp_path)

    out = _request(service, ctx)

    assert out['status'] == 'ready'
    assert out['export_id'] == spec.export_id
    assert out['url'] == store.signed_url(_keys(spec.export_id).data('gene-finder'), URL_TTL)[0]
    assert runner.submitted == [] and budget.used_today() == 0


def test_lost_create_race_to_a_finished_job_whose_manifest_names_no_restrictions_serves_nothing(
        ctx, fetched, runner, budget, clock, tmp_path):
    spec, service, store, held = _race_to_a_finished_job(runner, budget, clock, tmp_path, keyless=True)

    out = _request(service, ctx)

    assert out == _changed(spec)
    # nothing was written, deleted or dropped on the way, and the winner's claim is as it was
    assert _stored(tmp_path) == held[0]
    assert store.read_json(_keys(spec.export_id).spec)['job_id'] == 'winner-job'
    assert runner.submitted == [] and budget.used_today() == 0


def test_lost_create_race_to_an_unsubmitted_winner_is_pending(ctx, fetched, runner, budget, clock, tmp_path):
    spec = _spec()
    store = _RacingStore(str(tmp_path / 'store'), {'spec': spec.to_json(), 'created_at': clock.now})
    service = _service(store, runner, budget, clock)

    assert _request(service, ctx) == {'export_id': spec.export_id, 'status': 'pending'}
    assert runner.submitted == []


def test_lost_create_race_with_the_spec_gone_is_busy_and_does_not_loop(ctx, fetched, runner, budget, clock,
                                                                        tmp_path):
    store = _RacingStore(str(tmp_path / 'store'), winner=None)
    service = _service(store, runner, budget, clock)

    out = _request(service, ctx)

    assert out == {'export_id': _spec().export_id, 'status': 'busy',
                   'reason': 'another request is starting this export; retry shortly'}
    assert store.creates == 1
    assert runner.submitted == [] and budget.used_today() == 0


# --- validation ---------------------------------------------------------------

def test_exports_not_enabled(service, ctx, store, runner, fetched):
    ctx.config.exports_enabled = False

    with pytest.raises(ToolInputError, match='^exports are not enabled for this portal$'):
        _request(service, ctx)
    with pytest.raises(ToolInputError, match='^exports are not enabled for this portal$'):
        service.status(ctx, _spec().export_id)

    assert fetched.calls == [] and runner.submitted == []


def test_bad_where_is_refused_before_anything_is_read(service, ctx, store, runner, fetched):
    with pytest.raises(ToolInputError, match='op'):
        _request(service, ctx, where=[{'field': 'p', 'op': '~', 'value': 1}])

    assert fetched.calls == [] and runner.submitted == []


NAN, INF = float('nan'), float('inf')


@pytest.mark.parametrize('clause, problem', [
    ({'field': 'p', 'op': '<', 'value': NAN}, 'not a finite number'),
    ({'field': 'p', 'op': '>', 'value': INF}, 'not a finite number'),
    ({'field': 'p', 'op': '<=', 'value': -INF}, 'not a finite number'),
    ({'field': 'n', 'op': '=', 'value': 2 ** 63}, 'outside the signed 64-bit range'),
    ({'field': 'n', 'op': '!=', 'value': -2 ** 63 - 1}, 'outside the signed 64-bit range'),
    ({'field': 'n', 'op': 'in', 'value': [1, NAN]}, 'not a finite number'),
    ({'field': 'n', 'op': 'in', 'value': [1, [2, {'x': 2 ** 64}]]}, 'outside the signed 64-bit range'),
])
def test_a_where_value_an_export_id_cannot_hold_is_refused(service, ctx, store, runner, fetched, clause, problem):
    # orjson writes NaN and infinities as null, so they would share an id with
    # null, and cannot write an int outside 64 bits at all
    where = [{'field': 'g', 'op': '=', 'value': 'a'}, clause]

    with pytest.raises(ToolInputError, match=rf'^where\[1\]: .*{problem}'):
        _request(service, ctx, where=where)

    assert fetched.calls == [] and runner.submitted == []
    assert store.read_json(_keys(_spec().export_id).spec) is None


@pytest.mark.parametrize('value', [2 ** 63 - 1, -2 ** 63, 1.7976931348623157e308, -0.0, True, None, [1, 'x', None]])
def test_where_values_at_the_edges_of_what_an_id_can_hold_are_accepted(service, ctx, runner, value):
    out = _request(service, ctx, where=[{'field': 'n', 'op': 'in', 'value': [value]}])

    assert out['status'] == 'pending' and len(runner.submitted) == 1


def test_wrong_key_count_is_an_input_error(service, ctx, runner):
    with pytest.raises(ToolInputError, match="takes 1 or 2 keys"):
        _request(service, ctx, keys=('a', 'b', 'c'))

    assert runner.submitted == []


def test_keys_the_query_layer_refuses_are_input_errors(service, ctx, store, runner, fetched):
    fetched.raises = ValueError('cannot parse locus "chrZ"')

    with pytest.raises(ToolInputError, match='cannot parse locus'):
        _request(service, ctx)

    assert not store.exists(_keys(_spec().export_id).spec)
    assert runner.submitted == []


def test_estimate_reader_is_unrestricted_and_closed(service, ctx, fetched):
    _request(service, ctx)

    (kind, args, kwargs), = fetched.calls
    assert kind == 'fetch'
    assert args == (ctx.config, ctx.engine, ctx.indexes[('gene-finder', 1)], ['T2D'])
    # byte ranges do not depend on who is reading
    assert kwargs == {'restricted': None}
    reader, = fetched.readers
    assert inspect.getgeneratorstate(reader.records) == inspect.GEN_CLOSED


def test_spec_carries_fields_where_and_generation(service, ctx, store):
    where = [{'field': 'p', 'op': '<', 'value': 0.05}]

    out = _request(service, ctx, fields=['g', 'p'], where=where)

    spec = _spec(fields=('g', 'p'), where=tuple(where))
    assert out['export_id'] == spec.export_id
    assert ExportSpec.from_json(store.read_json(_keys(spec.export_id).spec)['spec']) == spec


def test_spec_carries_the_fingerprint_of_the_anonymous_restrictions(service, ctx, store, monkeypatch):
    restricted = {'g': {'secret'}}
    asked = []
    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda c: asked.append(c) or restricted)

    out = _request(service, ctx)

    spec = _spec(restricted=restricted)
    assert asked == [ctx]
    assert out['export_id'] == spec.export_id != _spec().export_id
    assert ExportSpec.from_json(store.read_json(_keys(spec.export_id).spec)['spec']) == spec


def test_a_file_made_before_a_restriction_is_not_served_after_it(service, ctx, store, runner, monkeypatch):
    # published while nothing was restricted
    _publish(store, _spec())
    assert _request(service, ctx)['status'] == 'ready'

    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda c: {'g': {'secret'}})
    out = _request(service, ctx)

    # a different export, made afresh with the restriction applied
    assert out == {'export_id': _spec(restricted={'g': {'secret'}}).export_id, 'status': 'pending'}
    assert len(runner.submitted) == 1


# --- a manifest made under other restrictions -----------------------------------
#
# A new request after a keyword is restricted names a new export, but an id
# already handed out names the old one. It must never be served: it holds rows
# the portal now hides, and nothing else stops a caller who kept the id.

def test_status_of_an_export_made_before_a_restriction_serves_nothing_and_deletes_nothing(
        service, ctx, store, runner, budget, tmp_path, monkeypatch):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)
    _publish(store, spec)
    store.write_json(_keys(spec.export_id).error, {'reason': 'left by an earlier attempt'})
    before = _stored(tmp_path)
    used = budget.used_today()
    _restrict(monkeypatch)

    out = service.status(ctx, spec.export_id)

    # no url and no preview: the whole answer is that it failed
    assert out == _changed(spec)
    # the manifest, data, claim and error are the lifecycle rule's to remove, and
    # are all still there should the restriction be lifted
    assert set(before) == {f'exports/p/{spec.export_id}/{name}'
                           for name in ('manifest.json', 'gene-finder.jsonl.gz', 'spec.json', 'error.json')}
    assert _stored(tmp_path) == before
    assert budget.used_today() == used
    assert len(runner.submitted) == 1


@pytest.mark.parametrize('ask', ['request', 'status'])
@pytest.mark.parametrize('recorded', ['another', None], ids=['another fingerprint', 'no fingerprint'])
def test_a_manifest_that_does_not_name_the_current_restrictions_is_not_served(
        service, ctx, store, runner, budget, fetched, tmp_path, ask, recorded):
    # at the id the current restrictions give: the manifest of a job that ran
    # before manifests said what they were made under is one such
    spec = _spec()
    _publish(store, spec)
    _rewrite_manifest(store, spec, restrictions=recorded)
    before = _stored(tmp_path)

    out = _request(service, ctx) if ask == 'request' else service.status(ctx, spec.export_id)

    assert out == _changed(spec)
    assert _stored(tmp_path) == before
    # never started over it, or sized it, or charged for it
    assert runner.submitted == [] and fetched.calls == [] and budget.used_today() == 0


@pytest.mark.parametrize('ask', ['request', 'status'])
def test_a_stale_manifest_without_its_data_is_left_alone(service, ctx, store, runner, tmp_path, ask):
    # an export that is no longer servable is not one to tidy up either: its
    # manifest is dropped only once it is known to be this portal's own
    spec = _finished(service, ctx, store, runner)
    _rewrite_manifest(store, spec, restrictions='another')
    before = _stored(tmp_path)

    out = _request(service, ctx) if ask == 'request' else service.status(ctx, spec.export_id)

    assert out == _changed(spec)
    assert _stored(tmp_path) == before
    assert len(runner.submitted) == 1


def test_a_job_that_finished_after_a_restriction_was_added_is_not_served(
        service, ctx, store, runner, monkeypatch):
    # the manifest is not there when status looks for it, and is when the
    # succeeded job's claim is followed
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)
    runner.on_status = lambda ref: _publish(store, spec)
    _restrict(monkeypatch)

    out = service.status(ctx, spec.export_id)

    assert out == _changed(spec)
    keys = _keys(spec.export_id)
    assert store.exists(keys.manifest) and store.exists(keys.data('gene-finder'))
    assert store.read_json(keys.spec) == {'spec': spec.to_json(), 'created_at': START, 'job_id': 'job-0'}
    assert not store.exists(keys.error)
    assert len(runner.submitted) == 1


@pytest.mark.parametrize('ask', ['request', 'status'])
@pytest.mark.parametrize('recorded', ['another', None], ids=['another fingerprint', 'no fingerprint'])
def test_a_succeeded_job_whose_manifest_names_other_restrictions_is_not_served(
        service, ctx, store, runner, budget, ask, recorded):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)

    def finish(ref):
        _publish(store, spec)
        _rewrite_manifest(store, spec, restrictions=recorded)

    runner.on_status = finish
    used = budget.used_today()

    out = _request(service, ctx) if ask == 'request' else service.status(ctx, spec.export_id)

    assert out == _changed(spec)
    assert store.exists(_keys(spec.export_id).manifest) and store.exists(_keys(spec.export_id).spec)
    assert len(runner.submitted) == 1 and budget.used_today() == used


@pytest.mark.parametrize('ask', ['request', 'status'])
def test_an_export_made_under_the_current_restrictions_is_served(service, ctx, store, runner, monkeypatch, ask):
    _restrict(monkeypatch)
    spec = _spec(restricted=RESTRICTED)
    manifest = _publish(store, spec)

    out = _request(service, ctx) if ask == 'request' else service.status(ctx, spec.export_id)

    assert out['status'] == 'ready'
    assert out['url'] == store.signed_url(manifest['data_key'], URL_TTL)[0]
    assert out['preview'] == manifest['preview']
    assert runner.submitted == []


def test_an_export_is_served_again_once_the_restriction_is_lifted(service, ctx, store, monkeypatch):
    spec = _spec()
    _publish(store, spec)

    _restrict(monkeypatch)
    assert service.status(ctx, spec.export_id) == _changed(spec)

    # nothing was deleted, so the file is as good as it was
    _restrict(monkeypatch, None)
    assert service.status(ctx, spec.export_id)['status'] == 'ready'


def test_status_reads_the_restrictions_once(service, ctx, store, runner, monkeypatch):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('succeeded', None)
    runner.on_status = lambda ref: _publish(store, spec)
    asked = []
    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda c: asked.append(c))

    # finds no manifest, then follows the claim, and finds it there
    assert service.status(ctx, spec.export_id)['status'] == 'ready'

    assert asked == [ctx]


@pytest.mark.parametrize('manifest', [{}, {'restrictions': None}, {'restrictions': 'abc'}],
                         ids=['no field', 'a null field', 'a fingerprint'])
@pytest.mark.parametrize('current', [None, 0, b'abc'], ids=['None', '0', 'bytes'])
def test_nothing_was_made_under_a_current_fingerprint_that_is_not_one(manifest, current):
    # a caller that forgot to pass the fingerprint, or passed None, must fail
    # closed: None is what a manifest with no field reads as, so equality alone
    # would take every such manifest for current
    assert exports._made_under(manifest, current) is False


def test_a_manifest_was_made_under_the_fingerprint_it_names_and_no_other():
    assert exports._made_under({'restrictions': 'abc'}, 'abc') is True
    assert exports._made_under({'restrictions': 'abc'}, 'abd') is False
    assert exports._made_under({}, 'abc') is False


# --- whole-index exports ------------------------------------------------------

def test_whole_index_estimate_scales_compressed():
    config = SimpleNamespace(s3_bucket='b')
    unbounded = [RecordSource(key='a.json.gz', start=0, end=1000, bounded=False)]
    bounded = [RecordSource(key='a.json.gz', start=0, end=1000, bounded=True)]

    # a listing gives a compressed object's stored size, about a quarter of what is read
    assert estimate_read_bytes(
        RecordReader(config, unbounded, SimpleNamespace(compressed=True)), SimpleNamespace(compressed=True)) == 4000
    assert estimate_read_bytes(
        RecordReader(config, unbounded, SimpleNamespace(compressed=False)), SimpleNamespace(compressed=False)) == 1000
    # bounded offsets are already the bytes read
    assert estimate_read_bytes(
        RecordReader(config, bounded, SimpleNamespace(compressed=True)), SimpleNamespace(compressed=True)) == 1000


def test_whole_index_export_uses_the_lowest_arity(service, ctx, store, fetched, budget):
    out = _request(service, ctx, keys=None)

    spec = _spec(arity=1, keys=None)
    assert out == {'export_id': spec.export_id, 'status': 'pending'}
    # the objects of the arity-1 index are listed, and no reader is built
    (kind, args, kwargs), = fetched.calls
    assert (kind, args, kwargs) == ('list_objects', ('bucket', 'root/finder/'), {})
    assert ExportSpec.from_json(store.read_json(_keys(spec.export_id).spec)['spec']) == spec
    assert budget.used_today() == SIZE


def test_whole_index_export_of_a_compressed_index_is_scaled(service, ctx, fetched, budget):
    out = _request(service, ctx, index='packed', keys=None)

    assert out['export_id'] == _spec(index='packed', arity=2, keys=None).export_id
    assert fetched.calls[0][1] == ('bucket', 'root/packed2/')
    # a listing gives a compressed object's stored size, about a quarter of what is read
    assert budget.used_today() == 4 * SIZE


def test_whole_index_estimate_counts_only_data_objects(service, ctx, fetched, budget):
    fetched.objects = [_object('packed2/a.json.gz', 100), _object('packed2/a.json.gz.gzi', 50),
                       _object('packed2/b.json.gz', 200), _object('packed2/b.json.gz.gzi.gz', 7)]

    assert _request(service, ctx, index='packed', keys=None)['status'] == 'pending'

    assert budget.used_today() == 4 * 300
    assert fetched.listed == 4


def test_whole_index_estimate_stops_listing_once_over_the_cap(service, ctx, store, runner, budget, fetched):
    # a big index is refused after listing just past the cap, not after listing all of it
    fetched.objects = [_object(f'finder/{i}.json', GIB) for i in range(1000)]

    out = _request(service, ctx, keys=None)

    spec = _spec(keys=None)
    assert out == {'export_id': spec.export_id, 'status': 'refused', 'refusal': 'size',
                   'reason': "export would read more than 3.0 GiB; the limit is 2 GiB. "
                             "Narrow the keys; a where clause filters rows but does not reduce the read"}
    # two reach the cap exactly, which is allowed; the third passes it
    assert fetched.listed == 3
    assert not store.exists(_keys(spec.export_id).spec)
    assert runner.submitted == [] and budget.used_today() == 0


def test_whole_index_estimate_of_a_compressed_index_stops_on_the_scaled_total(service, ctx, fetched):
    fetched.objects = [_object(f'packed2/{i}.json.gz', 300 * 1024 ** 2) for i in range(1000)]

    out = _request(service, ctx, index='packed', keys=None)

    # 4 x 300 MiB a object: 1.2 GiB after one, 2.3 GiB after two
    assert out['status'] == 'refused' and 'more than 2.3 GiB' in out['reason']
    assert fetched.listed == 2


def test_whole_index_exactly_at_the_cap_is_accepted(service, ctx, fetched, runner):
    fetched.objects = [_object('finder/a.json', MAX_BYTES - 1), _object('finder/b.json', 1)]

    assert _request(service, ctx, keys=None)['status'] == 'pending'
    assert fetched.listed == 2 and len(runner.submitted) == 1


def test_whole_index_reloads_for_a_new_name(service, ctx, db, fetched):
    db.indexes[('added', 1)] = Index('added', 'Added', 'added/', 'gene', BUILT, False)

    assert _request(service, ctx, index='added', keys=None)['status'] == 'pending'
    assert db.reads == 1


def test_whole_index_of_an_unknown_name_is_an_input_error(service, ctx, db, fetched):
    with pytest.raises(ToolInputError, match="^unknown index 'nope'; call list_indexes$"):
        _request(service, ctx, index='nope', keys=None)

    assert db.reads == 1 and fetched.calls == []


def test_whole_index_of_an_unbuilt_index_is_an_input_error(service, ctx, fetched):
    with pytest.raises(ToolInputError, match='not built'):
        _request(service, ctx, index='pending-index', keys=None)

    assert fetched.calls == []


# --- status -------------------------------------------------------------------

def test_status_unknown_id(service, ctx):
    export_id = 'a' * 24

    assert service.status(ctx, export_id) == {'export_id': export_id, 'status': 'unknown'}


def test_status_follows_the_job(service, ctx, runner):
    export_id = _request(service, ctx)['export_id']

    assert service.status(ctx, export_id) == {'export_id': export_id, 'status': 'pending'}

    runner.states['job-0'] = ('failed', 'exit 1')
    assert service.status(ctx, export_id) == {'export_id': export_id, 'status': 'failed', 'reason': 'exit 1'}
    assert len(runner.submitted) == 1


@pytest.mark.parametrize('state, runner_reason, expected', [
    # killed before it could write why, as an out-of-memory job is
    ('failed', 'OutOfMemoryError: Container killed due to memory usage',
     'OutOfMemoryError: Container killed due to memory usage'),
    ('failed', None, 'export failed'),
    ('unknown', None, 'export failed'),
    ('succeeded', None, 'the export job finished without a result; request it again'),
])
def test_a_failure_status_reported_stays_failed(service, ctx, store, runner, clock, state, runner_reason, expected):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = (state, runner_reason)
    clock.now += 60
    failed = {'export_id': spec.export_id, 'status': 'failed', 'reason': expected}

    assert service.status(ctx, spec.export_id) == failed

    # the claim is gone, but what became of it is kept, as the job keeps its own account
    assert not store.exists(_keys(spec.export_id).spec)
    assert store.read_json(_keys(spec.export_id).error) == {'reason': expected}
    assert service.status(ctx, spec.export_id) == failed
    assert service.status(ctx, spec.export_id) == failed


def test_a_failure_the_job_wrote_down_is_left_as_it_wrote_it(service, ctx, store, runner):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('failed', 'exit 1')
    written = {'reason': 'index was rebuilt; request the export again', 'detail': 'kept'}
    store.write_json(_keys(spec.export_id).error, written)

    assert service.status(ctx, spec.export_id)['reason'] == written['reason']
    assert store.read_json(_keys(spec.export_id).error) == written


def test_a_failure_reported_is_cleared_by_the_next_claim(service, ctx, store, runner):
    spec = _spec()
    _request(service, ctx)
    runner.states['job-0'] = ('failed', 'exit 1')
    assert service.status(ctx, spec.export_id)['status'] == 'failed'

    assert _request(service, ctx) == {'export_id': spec.export_id, 'status': 'pending'}

    assert not store.exists(_keys(spec.export_id).error)
    assert service.status(ctx, spec.export_id) == {'export_id': spec.export_id, 'status': 'pending'}
    assert len(runner.submitted) == 2


def test_status_reports_an_error_file_without_a_spec(service, ctx, store):
    # the job refused the export, wrote why, and dropped the claim itself
    export_id = _spec().export_id
    store.write_json(_keys(export_id).error, {'reason': 'index was rebuilt; request the export again'})

    assert service.status(ctx, export_id) == {
        'export_id': export_id, 'status': 'failed', 'reason': 'index was rebuilt; request the export again'}


@pytest.mark.parametrize('export_id', [
    '../../../etc/passwd',
    'A' * 24,
    'a' * 23,
    'a' * 25,
    'a' * 24 + '\n',
    'a' * 12 + '/' + 'a' * 11,
    'g' * 24,
])
def test_status_rejects_malformed_ids(service, ctx, export_id):
    with pytest.raises(ToolInputError, match='^unknown export id format$'):
        service.status(ctx, export_id)


# --- building the service -----------------------------------------------------

MINIMAL = {
    'BIOINDEX_S3_BUCKET': 'test-bucket',
    'BIOINDEX_RDS_INSTANCE': 'test-instance',
    'BIOINDEX_RDS_USERNAME': 'user',
    'BIOINDEX_RDS_PASSWORD': 'pass',
    'BIOINDEX_BIO_SCHEMA': 'testbio',
    'BIOINDEX_MCP_ENABLED': 'true',
}


def _portal(name, **settings):
    with patch('bioindex.lib.config.describe_rds_instance',
               return_value={'host': 'h', 'port': 3306, 'name': 'test-instance'}):
        config = Config.from_dict({**MINIMAL, **settings})
    return PortalContext(name=name, config=config, engine=None, indexes={})


def test_build_without_exports_enabled_is_none():
    assert build_export_service([_portal('a'), _portal('b', BIOINDEX_EXPORT_STORE='local')]) is None


def test_build_refuses_settings_that_differ(tmp_path):
    contexts = [
        _portal('a', BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path), BIOINDEX_EXPORT_MAX_BYTES='100'),
        _portal('b', BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path), BIOINDEX_EXPORT_MAX_BYTES='200'),
    ]

    with pytest.raises(RuntimeError, match='export_max_bytes differs'):
        build_export_service(contexts)


def test_build_refuses_exports_without_mcp(tmp_path):
    local = dict(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                 BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path))
    contexts = [
        _portal('b', BIOINDEX_MCP_ENABLED='false', **local),
        _portal('c', **local),
        _portal('a', BIOINDEX_MCP_ENABLED='false', **local),
    ]

    with pytest.raises(ValueError) as e:
        build_export_service(contexts)

    message = str(e.value)
    assert 'a, b' in message          # every such portal, sorted
    assert 'c' not in message.split(':')[-1]
    assert 'BIOINDEX_EXPORTS_ENABLED' in message and 'BIOINDEX_MCP_ENABLED' in message


def test_build_checks_mcp_before_the_store():
    # without a store the service used to warn and give up; exports without MCP are refused first
    with pytest.raises(ValueError, match='BIOINDEX_MCP_ENABLED'):
        build_export_service([_portal('a', BIOINDEX_MCP_ENABLED='false', BIOINDEX_EXPORTS_ENABLED='true')])


def test_build_ignores_settings_of_portals_without_exports(tmp_path):
    contexts = [
        _portal('a', BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path)),
        _portal('b', BIOINDEX_EXPORT_STORE='s3'),
    ]

    assert isinstance(build_export_service(contexts), ExportService)


def test_build_without_a_store_is_none_and_warns(caplog):
    contexts = [_portal('a', BIOINDEX_EXPORTS_ENABLED='true'), _portal('b', BIOINDEX_EXPORTS_ENABLED='true'),
                _portal('c')]

    with caplog.at_level(logging.WARNING, logger='bioindex.lib.exports'):
        assert build_export_service(contexts) is None

    warning, = [r for r in caplog.records if r.name == 'bioindex.lib.exports']
    assert warning.levelno == logging.WARNING
    assert warning.getMessage() == (
        'exports are enabled for a, b but BIOINDEX_EXPORT_STORE is not set; no portal will offer exports')


S3_STORE = dict(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='s3', BIOINDEX_EXPORT_BUCKET='test-exports')
RUNNER_REQUIRED = '^BIOINDEX_EXPORT_RUNNER must be set when BIOINDEX_EXPORT_STORE is s3 or cloudfront$'


@pytest.fixture
def s3_client(monkeypatch):
    # an S3 store builds its client at once; nothing here may reach AWS
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **k: MagicMock(name='s3'))


@pytest.mark.parametrize('runner', [None, ''])
def test_build_with_an_s3_store_and_no_runner_fails(s3_client, runner):
    # left unset, a web task would run every export itself
    settings = dict(S3_STORE) if runner is None else dict(S3_STORE, BIOINDEX_EXPORT_RUNNER=runner)

    with pytest.raises(ValueError, match=RUNNER_REQUIRED):
        build_export_service([_portal('a', **settings)])


def test_build_with_an_s3_store_and_the_local_runner_named_is_allowed(s3_client):
    # a development box exporting to a real bucket
    service = build_export_service([_portal('a', BIOINDEX_EXPORT_RUNNER='local', **S3_STORE)])

    assert isinstance(service.store, export_store.S3ExportStore)
    assert isinstance(service.runner, LocalRunner)


def test_build_with_a_local_store_and_no_runner_runs_locally(tmp_path):
    contexts = [_portal('a', BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                        BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path))]

    assert contexts[0].config.export_runner is None
    assert isinstance(build_export_service(contexts).runner, LocalRunner)


def test_build_with_a_cloudfront_store_signs_its_urls(monkeypatch):
    # the web side is where urls are signed, so it keeps the signing store
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.NoEncryption()).decode()
    monkeypatch.setattr(export_store.aws, 'secret_lookup', lambda secret_id: {'private_key': pem})
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **kw: MagicMock())
    # a store beside which the runner must be named; local keeps this off Batch
    contexts = [_portal('a', BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='cloudfront',
                        BIOINDEX_EXPORT_BUCKET='the-bucket', BIOINDEX_EXPORT_CF_DOMAIN='dxyz.cloudfront.net',
                        BIOINDEX_EXPORT_CF_KEY_ID='KTEST', BIOINDEX_EXPORT_CF_PRIVATE_KEY_SECRET='the-secret',
                        BIOINDEX_EXPORT_RUNNER='local')]

    service = build_export_service(contexts)

    assert isinstance(service.store, CloudFrontExportStore)
    assert service.store.signed_url('exports/a/x/data.jsonl.gz', 60)[0].startswith(
        'https://dxyz.cloudfront.net/exports/a/x/data.jsonl.gz?Expires=')


def test_build_with_a_local_store(tmp_path):
    contexts = [_portal('a', BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                        BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path), BIOINDEX_EXPORT_PREFIX='exp',
                        BIOINDEX_EXPORT_MAX_BYTES='100', BIOINDEX_EXPORT_MAX_QUEUED='3',
                        BIOINDEX_EXPORT_URL_TTL='60', BIOINDEX_EXPORT_DAILY_BYTES='1000')]

    service = build_export_service(contexts)

    assert isinstance(service.store, LocalExportStore)
    assert isinstance(service.runner, LocalRunner)
    assert isinstance(service.budget, LocalBudget)
    assert (service.prefix, service.max_bytes, service.max_queued, service.url_ttl) == ('exp', 100, 3, 60)
    assert service.budget.reserve(1000) and not service.budget.reserve(1)
