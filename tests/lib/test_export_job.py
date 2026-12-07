"""
The export job runs where nobody is watching: a Batch container, or a child of
the server. These pin what it leaves behind. A finished export is a complete
data object and a manifest, in that order; a refused one is an error file and
no claim; a failed one is an error file and no data, with the claim kept for
the retry. And the job never touches anything outside its own export's
directory.
"""
import datetime
import gzip
import itertools
import logging
import pathlib
import re
import urllib.parse
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import botocore.exceptions
import orjson
import pytest
from click.testing import CliRunner

from bioindex.lib import export_store, exports
from bioindex.lib.agent_tools import restrictions_fingerprint
from bioindex.lib.config import Config
from bioindex.lib.export_budget import LocalBudget
from bioindex.lib.export_store import LocalExportStore
from bioindex.lib.exports import ExportKeys, ExportService, ExportSpec, export_settings
from bioindex.lib.index import Index
from bioindex.lib.portal_context import PortalContext
from bioindex.main import cli
from tests.lib.fake_reader import fail_source, make_reader

BUILT = datetime.datetime(2026, 1, 1)
GENERATION = 'gen-1'
PREFIX = 'exports'
GIB = 1024 ** 3
MAX_STRING = 12

# Three sources of three records, so the data crosses source boundaries and the
# order of the rows says whether the job kept the reader's order.
SRC = [
    [{'g': 'a', 'p': 0.5, 'n': 1}, {'g': 'b', 'p': 0.01, 'n': 2}, {'g': 'c', 'p': 0.2, 'n': 3}],
    [{'g': 'd', 'p': 0.05, 'n': 4}, {'g': 'e', 'p': 1e-9, 'n': 5}, {'g': 'f', 'p': 0.9, 'n': 6}],
    [{'g': 'g', 'p': 0.3, 'n': 7}, {'g': 'h', 'p': 0.4, 'n': 8}, {'g': 'i', 'p': 0.7, 'n': 9}],
]

MINIMAL = {
    'BIOINDEX_S3_BUCKET': 'test-bucket',
    'BIOINDEX_RDS_INSTANCE': 'test-instance',
    'BIOINDEX_RDS_USERNAME': 'user',
    'BIOINDEX_RDS_PASSWORD': 'pass',
    'BIOINDEX_BIO_SCHEMA': 'testbio',
}


def _config(**settings):
    with patch('bioindex.lib.config.describe_rds_instance',
               return_value={'host': 'h', 'port': 3306, 'name': 'test-instance'}):
        return Config.from_dict({**MINIMAL, **settings})


def _indexes():
    return {
        ('gene-finder', 1): Index('gene-finder', 'GeneFinder', 'finder/', 'phenotype', BUILT, False),
        ('gene-finder', 2): Index('gene-finder', 'GeneFinder2', 'finder2/', 'phenotype,ancestry', BUILT, False),
    }


def _spec(index='gene-finder', arity=1, keys=('T2D',), fields=None, where=None, generation=GENERATION,
          restricted=None):
    # job_ctx has no portal database, so nothing is restricted unless a test says so
    return ExportSpec(portal='p', index=index, arity=arity, keys=keys, fields=fields, where=where,
                      generation=generation, restrictions=restrictions_fingerprint(restricted))


def _keys(spec):
    return ExportKeys(PREFIX, spec.portal, spec.export_id)


@pytest.fixture
def store(tmp_path):
    return LocalExportStore(str(tmp_path / 'store'))


@pytest.fixture
def job_ctx():
    config = SimpleNamespace(exports_enabled=True, mcp_max_string=MAX_STRING, s3_bucket='bucket',
                             s3_path=lambda prefix: f'root/{prefix}')
    return PortalContext(name='p', config=config, engine=MagicMock(), indexes=_indexes())


@pytest.fixture
def fetched(monkeypatch):
    """
    Stand in for query.fetch and query.fetch_all with a real RecordReader over
    in-memory records, which applies whatever `restricted` it is given; and
    for the listing a whole-index request estimates from, one small object a
    source, which is not a read and so is not in `calls`.
    """
    held = SimpleNamespace(calls=[], readers=[], sources=SRC)

    def answer(kind, args, kwargs):
        held.calls.append((kind, args, kwargs))
        reader = make_reader(monkeypatch, held.sources, restricted=kwargs.get('restricted'))
        held.readers.append(reader)
        return reader

    def list_objects(bucket, prefix, **kwargs):
        return iter([{'Key': f'{prefix}{i}.json', 'Size': 100} for i, _ in enumerate(held.sources)])

    monkeypatch.setattr(exports.query, 'fetch', lambda *a, **kw: answer('fetch', a, kw))
    monkeypatch.setattr(exports.query, 'fetch_all', lambda *a, **kw: answer('fetch_all', a, kw))
    monkeypatch.setattr(exports.query, 'list_objects', list_objects)
    return held


@pytest.fixture
def job(store, job_ctx, fetched, tmp_path, monkeypatch):
    """
    Everything the job reaches outside itself, faked: the settings the process
    would be configured with, the portal it would connect to and the index
    generation it would read.
    """
    config = _config(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                     BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path / 'store'))
    held = SimpleNamespace(configs=[config], ctx=job_ctx, loaded=[], generation=GENERATION)

    def load(portal):
        held.loaded.append(portal)
        return held.ctx

    monkeypatch.setattr(exports, 'job_configs', lambda: held.configs)
    monkeypatch.setattr(exports, 'load_job_context', load)
    monkeypatch.setattr(exports, 'index_generation', lambda engine, name: held.generation)
    return held


def _claim(store, spec, job_id='job-0'):
    """The spec file the web side leaves for a job: an envelope around the spec."""
    store.write_json(_keys(spec).spec, {'spec': spec.to_json(), 'created_at': 1.0, 'job_id': job_id})
    return store.uri(_keys(spec).spec)


def _rows(store, key):
    with gzip.open(store.uri(key), 'rb') as f:
        return [orjson.loads(line) for line in f.read().splitlines()]


def _files(store):
    root = store._root
    return sorted(p.relative_to(root).as_posix() for p in root.rglob('*') if p.is_file())


def _run(uri):
    return exports.run_export_job(uri)


# --- a finished export ----------------------------------------------------------

def test_job_writes_all_matching_rows_across_three_sources(job, store, fetched):
    spec = _spec(keys=None)
    uri = _claim(store, spec)

    assert _run(uri) == 0

    assert _rows(store, _keys(spec).data('gene-finder')) == [r for source in SRC for r in source]
    manifest = store.read_json(_keys(spec).manifest)
    assert manifest['rows'] == 9
    assert job.loaded == ['p']
    # a whole-index export scans the index: no keys to look up
    (kind, args, kwargs), = fetched.calls
    assert kind == 'fetch_all'
    assert args[0] is job.ctx.config and args[1] is job.ctx.indexes[('gene-finder', 1)]


def test_job_reads_the_given_keys_of_the_given_arity(job, store, fetched):
    spec = _spec(index='gene-finder', arity=2, keys=('T2D', 'EUR'))
    uri = _claim(store, spec)

    assert _run(uri) == 0

    (kind, args, kwargs), = fetched.calls
    assert kind == 'fetch'
    config, engine, found, keys = args
    assert (config, engine, found) == (job.ctx.config, job.ctx.engine, job.ctx.indexes[('gene-finder', 2)])
    assert keys == ['T2D', 'EUR']
    assert kwargs == {'restricted': None}


def test_job_manifest_is_what_the_service_turns_into_ready(job, store):
    spec = _spec(keys=('T2D',))
    keys = _keys(spec)

    before = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    assert _run(_claim(store, spec)) == 0
    after = datetime.datetime.now(datetime.timezone.utc)

    manifest = store.read_json(keys.manifest)
    created_at = manifest.pop('created_at')
    assert re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ', created_at)
    stamp = datetime.datetime.strptime(created_at, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=datetime.timezone.utc)
    assert before <= stamp <= after

    data_key = keys.data('gene-finder')
    assert manifest == {
        'export_id': spec.export_id,
        'status': 'ready',
        'index': 'gene-finder',
        'keys': ['T2D'],
        'format': 'jsonl.gz',
        'rows': 9,
        'bytes': store.size(data_key),
        'fields': ['g', 'p', 'n'],
        'preview': [r for source in SRC for r in source][:5],
        'generation': GENERATION,
        'restrictions': spec.restrictions,
        'data_key': data_key,
    }
    # the manifest is the one thing a ready export needs: it names a real object
    assert store.exists(manifest['data_key'])


def test_job_manifest_of_a_whole_index_export_has_no_keys(job, store):
    spec = _spec(keys=None)

    assert _run(_claim(store, spec)) == 0

    assert store.read_json(_keys(spec).manifest)['keys'] is None


def test_job_projects_fields_and_previews_five(job, store):
    # 'zzz' is on no record; the others are kept in the order they were asked for
    spec = _spec(keys=None, fields=('n', 'g', 'zzz'))

    assert _run(_claim(store, spec)) == 0

    expected = [{'n': r['n'], 'g': r['g']} for source in SRC for r in source]
    assert _rows(store, _keys(spec).data('gene-finder')) == expected
    manifest = store.read_json(_keys(spec).manifest)
    assert manifest['fields'] == ['n', 'g']
    assert manifest['preview'] == expected[:5]
    assert manifest['rows'] == 9


def test_job_fields_are_the_union_in_first_seen_order(job, store, fetched):
    fetched.sources = [[{'a': 1}, {'b': 2, 'a': 3}], [{'c': 4}, {'b': 5, 'd': 6}]]
    spec = _spec(keys=None)

    assert _run(_claim(store, spec)) == 0

    assert store.read_json(_keys(spec).manifest)['fields'] == ['a', 'b', 'c', 'd']


def test_job_projection_keeps_rows_that_lack_every_field(job, store, fetched):
    # a row with none of the requested fields is still a row: the where clause
    # decided what matched, the projection only chooses what to show of it
    fetched.sources = [[{'a': 1}, {'x': 2}]]
    spec = _spec(keys=None, fields=('a',))

    assert _run(_claim(store, spec)) == 0

    assert _rows(store, _keys(spec).data('gene-finder')) == [{'a': 1}, {}]
    assert store.read_json(_keys(spec).manifest)['fields'] == ['a']


def test_job_applies_where_before_projecting(job, store):
    # the field filtered on is not one of the fields written
    spec = _spec(keys=None, fields=('g',), where=({'field': 'n', 'op': '>=', 'value': 8},))

    assert _run(_claim(store, spec)) == 0

    assert _rows(store, _keys(spec).data('gene-finder')) == [{'g': 'h'}, {'g': 'i'}]
    assert store.read_json(_keys(spec).manifest)['rows'] == 2


def test_job_clips_the_preview_but_never_the_data(job, store, fetched):
    long = 'x' * 50
    fetched.sources = [[{'g': long, 'n': 1, 'nested': {'s': long}}]]
    spec = _spec(keys=None)

    assert _run(_claim(store, spec)) == 0

    clipped = f"{'x' * MAX_STRING}…[+{50 - MAX_STRING} chars]"
    manifest = store.read_json(_keys(spec).manifest)
    # only a top-level string is shortened, which is all the shaper does
    assert manifest['preview'] == [{'g': clipped, 'n': 1, 'nested': {'s': long}}]
    assert _rows(store, _keys(spec).data('gene-finder')) == [{'g': long, 'n': 1, 'nested': {'s': long}}]


def test_job_applies_restrictions(job, store, fetched, monkeypatch):
    restricted = {'g': {'b', 'e'}}
    asked = []
    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda ctx: asked.append(ctx) or restricted)
    spec = _spec(keys=None, restricted=restricted)

    assert _run(_claim(store, spec)) == 0

    # the restrictions it checked against the spec are the ones it read with
    assert asked == [job.ctx]
    (kind, args, kwargs), = fetched.calls
    assert kwargs['restricted'] is restricted
    rows = _rows(store, _keys(spec).data('gene-finder'))
    assert [r['g'] for r in rows] == ['a', 'c', 'd', 'f', 'g', 'h', 'i']
    manifest = store.read_json(_keys(spec).manifest)
    assert manifest['rows'] == 7
    assert 'b' not in [r['g'] for r in manifest['preview']]


def test_job_manifest_names_the_restrictions_the_file_was_made_under(job, store, monkeypatch):
    # the service hands a file out only while the portal's restrictions are
    # still the ones it was made under, so the manifest has to say which they were
    restricted = {'g': {'b', 'e'}}
    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda ctx: restricted)
    spec = _spec(keys=None, restricted=restricted)

    assert _run(_claim(store, spec)) == 0

    manifest = store.read_json(_keys(spec).manifest)
    assert manifest['restrictions'] == spec.restrictions == restrictions_fingerprint(restricted)
    assert manifest['restrictions'] != restrictions_fingerprint(None)


def test_job_data_is_gzip_with_no_timestamp(job, store):
    # a retry writes the same bytes as the attempt it replaces, so the header
    # holds no time: bytes 4-8 of a gzip member are its mtime
    spec = _spec(keys=None)

    _run(_claim(store, spec))

    data = pathlib.Path(store.uri(_keys(spec).data('gene-finder'))).read_bytes()
    assert data[:2] == b'\x1f\x8b'
    assert data[4:8] == b'\x00\x00\x00\x00'


def test_job_deletes_a_stale_error_on_success(job, store):
    spec = _spec(keys=None)
    keys = _keys(spec)
    store.write_json(keys.error, {'reason': 'export failed'})

    assert _run(_claim(store, spec)) == 0

    assert not store.exists(keys.error)
    assert store.exists(keys.manifest)


def test_job_that_cannot_delete_a_stale_error_still_succeeds(job, store, monkeypatch, caplog):
    # the export is published once its manifest is written; what follows is tidying
    spec = _spec(keys=None)
    keys = _keys(spec)
    store.write_json(keys.error, {'reason': 'export failed'})
    delete = LocalExportStore.delete

    def refuse_the_error(self, key):
        if key == keys.error:
            raise OSError('permission denied')
        return delete(self, key)

    monkeypatch.setattr(LocalExportStore, 'delete', refuse_the_error)

    with caplog.at_level(logging.WARNING, logger='bioindex.lib.exports'):
        assert _run(_claim(store, spec)) == 0

    assert store.read_json(keys.manifest)['rows'] == 9
    assert store.exists(keys.data('gene-finder'))
    assert store.exists(keys.spec)
    record, = [r for r in caplog.records if r.name == 'bioindex.lib.exports' and r.levelno >= logging.WARNING]
    assert record.levelno == logging.WARNING
    assert record.getMessage() == f'export {spec.export_id} is published, but its stale {keys.error} was not deleted'
    assert isinstance(record.exc_info[1], OSError)


def test_job_leaves_its_claim_for_the_service_to_drop(job, store):
    # the service drops a claim whose job succeeded, once it has the manifest
    spec = _spec(keys=None)

    assert _run(_claim(store, spec)) == 0

    assert store.exists(_keys(spec).spec)


def test_job_closes_the_reader_when_writing_fails(job, store, fetched, monkeypatch):
    closed = []

    def records():
        try:
            yield from (r for source in SRC for r in source)
        finally:
            closed.append(True)

    reader = SimpleNamespace(records=records())
    monkeypatch.setattr(exports.query, 'fetch_all', lambda *a, **kw: reader)
    calls = iter([True, RuntimeError('boom')])

    def predicate(record):
        outcome = next(calls)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(exports.shape, 'compile_where', lambda where: predicate)

    assert _run(_claim(store, _spec(keys=None))) == 1

    assert closed == [True]


# --- refusals --------------------------------------------------------------------

def test_job_refuses_when_generation_changed(job, store, fetched):
    spec = _spec(keys=None)
    keys = _keys(spec)
    job.generation = 'gen-2'

    assert _run(_claim(store, spec)) == 3

    assert store.read_json(keys.error) == {'reason': 'index was rebuilt; request the export again'}
    assert not store.exists(keys.spec)
    assert not store.exists(keys.data('gene-finder'))
    assert not store.exists(keys.manifest)
    # it never started reading
    assert fetched.calls == []


@pytest.mark.parametrize('asked_with, now', [
    (None, {'g': {'b'}}),             # a keyword restricted since the request
    ({'g': {'b'}}, None),             # a restriction lifted since the request
    ({'g': {'b'}}, {'g': {'b', 'e'}}),
])
def test_job_refuses_when_the_restrictions_changed(job, store, fetched, monkeypatch, asked_with, now):
    monkeypatch.setattr(exports, 'anonymous_restrictions', lambda ctx: now)
    spec = _spec(keys=None, restricted=asked_with)
    keys = _keys(spec)

    assert _run(_claim(store, spec)) == 3

    assert store.read_json(keys.error) == {'reason': "the portal's restrictions changed; request the export again"}
    assert not store.exists(keys.spec)
    assert not store.exists(keys.data('gene-finder'))
    assert not store.exists(keys.manifest)
    assert fetched.calls == []


def test_job_refuses_portal_without_exports(job, store, fetched):
    spec = _spec(keys=None)
    keys = _keys(spec)
    job.ctx.config.exports_enabled = False

    assert _run(_claim(store, spec)) == 2

    assert store.read_json(keys.error) == {'reason': 'exports are not enabled for this portal'}
    assert not store.exists(keys.spec)
    assert _files(store) == [keys.error]
    assert fetched.calls == []


# --- failures --------------------------------------------------------------------

def test_job_failure_publishes_no_partial_object(job, store, fetched, monkeypatch, caplog):
    spec = _spec(keys=None)
    keys = _keys(spec)

    def broken(*args, **kwargs):
        reader = make_reader(monkeypatch, SRC)
        inner = reader.records

        def records():
            # partway: some rows are already in the data object being written
            yield from itertools.islice(inner, 4)
            raise OSError('connection reset')

        reader.records = records()
        return reader

    monkeypatch.setattr(exports.query, 'fetch_all', broken)
    uri = _claim(store, spec)

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(uri) == 1

    assert not store.exists(keys.data('gene-finder'))
    assert not store.exists(keys.manifest)
    # the half-written file is not left beside the objects either
    assert _files(store) == sorted([keys.error, keys.spec])
    # only a reason that is safe to show leaves the job; the cause is in the log
    assert store.read_json(keys.error) == {'reason': 'export failed'}
    record, = [r for r in caplog.records if r.exc_info]
    assert isinstance(record.exc_info[1], OSError)
    # the claim stays, so the retry has something to run and the web side sees FAILED
    assert store.read_json(keys.spec)['spec'] == spec.to_json()


@pytest.mark.parametrize('source_index', [0, 1, 2])
def test_job_publishes_nothing_when_a_source_could_not_be_read(job, store, fetched, monkeypatch, caplog,
                                                              source_index):
    # a query serves what it could read; an export is shared by id and kept, so
    # a short one must never be published as if it were whole
    spec = _spec(keys=None)
    keys = _keys(spec)
    bad = []

    def short(*args, **kwargs):
        reader = make_reader(monkeypatch, SRC)

        def denied(lines):
            raise botocore.exceptions.ClientError(
                {'Error': {'Code': 'AccessDenied', 'Message': 'denied'}}, 'GetObject')

        bad.append(fail_source(monkeypatch, reader, source_index, denied))
        return reader

    monkeypatch.setattr(exports.query, 'fetch_all', short)
    uri = _claim(store, spec)

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(uri) == 1

    assert not store.exists(keys.data('gene-finder'))
    assert not store.exists(keys.manifest)
    assert _files(store) == sorted([keys.error, keys.spec])
    assert store.read_json(keys.error) == {'reason': 'export failed'}
    record, = [r for r in caplog.records if r.exc_info]
    assert str(record.exc_info[1]).startswith(f'1 source(s) could not be read, the first {bad[0]}')
    assert store.read_json(keys.spec)['spec'] == spec.to_json()


def test_job_failure_before_any_data_is_the_same(job, store, monkeypatch):
    spec = _spec(keys=None)
    keys = _keys(spec)

    def refuse_to_connect(portal):
        raise RuntimeError('database unreachable')

    monkeypatch.setattr(exports, 'load_job_context', refuse_to_connect)

    assert _run(_claim(store, spec)) == 1

    assert store.read_json(keys.error) == {'reason': 'export failed'}
    assert store.exists(keys.spec)
    assert not store.exists(keys.manifest)


def test_job_that_cannot_record_its_failure_still_exits_1(job, store, monkeypatch, caplog):
    spec = _spec(keys=None)
    uri = _claim(store, spec)
    monkeypatch.setattr(exports, 'load_job_context', MagicMock(side_effect=RuntimeError('database unreachable')))
    monkeypatch.setattr(LocalExportStore, 'write_json', MagicMock(side_effect=OSError('disk full')))

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(uri) == 1

    # both the failure and the failure to record it are in the log
    assert any(r.exc_info and 'database unreachable' in str(r.exc_info[1]) for r in caplog.records)
    assert any(r.exc_info and 'disk full' in str(r.exc_info[1]) for r in caplog.records)


# --- what the job refuses to touch -----------------------------------------------

def test_job_refuses_without_export_settings(job, store, fetched, caplog):
    spec = _spec(keys=None)
    uri = _claim(store, spec)
    before = _files(store)
    job.configs = [_config()]

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(uri) == 2

    assert 'exports are not enabled' in caplog.text
    assert _files(store) == before
    assert job.loaded == []


def test_job_refuses_without_a_store(job, store, caplog):
    spec = _spec(keys=None)
    uri = _claim(store, spec)
    before = _files(store)
    job.configs = [_config(BIOINDEX_EXPORTS_ENABLED='true')]

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(uri) == 2

    assert 'BIOINDEX_EXPORT_STORE' in caplog.text
    assert _files(store) == before
    assert job.loaded == []


def test_job_builds_its_store_without_signing(job, store, monkeypatch):
    # a job never signs a url, so it must not be made to read the signing key
    built = []

    def record(settings, **kwargs):
        built.append(kwargs)
        return store

    monkeypatch.setattr(exports, 'make_store', record)

    assert _run(_claim(store, _spec(keys=('T2D',)))) == 0

    assert built == [{'signing': False}]


def test_job_with_a_cloudfront_store_never_reads_the_signing_secret(job, monkeypatch, caplog):
    secret = MagicMock(side_effect=AssertionError('the job read the signing key'))
    monkeypatch.setattr(export_store.aws, 'secret_lookup', secret)
    client = MagicMock()
    client.get_object.side_effect = botocore.exceptions.ClientError(
        {'Error': {'Code': 'NoSuchKey'}}, 'GetObject')
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **kw: client)
    # no distribution settings at all: the job only reads and writes the bucket
    job.configs = [_config(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='cloudfront',
                           BIOINDEX_EXPORT_BUCKET='the-bucket')]

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(f's3://the-bucket/{_keys(_spec(keys=None)).spec}') == 2

    # it got as far as looking for the spec in the bucket
    assert 'no export spec' in caplog.text
    secret.assert_not_called()


def test_job_refuses_a_missing_spec(job, store, caplog):
    spec = _spec(keys=None)

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(store.uri(_keys(spec).spec)) == 2

    # a claim that was dropped has nobody waiting on it, so nothing is written
    assert 'no export spec' in caplog.text
    assert _files(store) == []
    assert job.loaded == []


def test_job_refuses_a_uri_outside_its_store(job, store, tmp_path, caplog):
    outside = tmp_path / 'elsewhere' / 'spec.json'
    outside.parent.mkdir()
    outside.write_bytes(orjson.dumps({'spec': _spec().to_json()}))

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(str(outside)) == 2

    assert 'not inside the export directory' in caplog.text
    assert _files(store) == []
    assert job.loaded == []


def test_job_refuses_a_spec_that_is_not_where_its_export_lives(job, store, caplog):
    # a spec filed under another export's directory must not make the job write there
    spec = _spec(keys=None)
    other = _spec(keys=('T2D',))
    key = _keys(other).spec
    store.write_json(key, {'spec': spec.to_json(), 'created_at': 1.0})
    before = _files(store)

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(store.uri(key)) == 2

    assert _files(store) == before
    assert job.loaded == []


def test_job_refuses_a_spec_for_a_portal_that_would_escape(job, store):
    spec = ExportSpec(portal='../other', index='gene-finder', arity=1, keys=None, fields=None, where=None,
                      generation=GENERATION, restrictions=restrictions_fingerprint(None))
    key = f'{PREFIX}/p/{spec.export_id}/spec.json'
    store.write_json(key, {'spec': spec.to_json(), 'created_at': 1.0})
    before = _files(store)

    assert _run(store.uri(key)) == 2

    assert _files(store) == before
    assert job.loaded == []


@pytest.mark.parametrize('doc', [
    {'created_at': 1.0},
    {'spec': {'portal': 'p'}},
    {'spec': {**_spec().to_json(), 'surprise': 1}},
    {'spec': 'not an object'},
])
def test_job_refuses_a_spec_it_cannot_read(job, store, doc, caplog):
    key = _keys(_spec()).spec
    store.write_json(key, doc)
    before = _files(store)

    with caplog.at_level(logging.ERROR, logger='bioindex.lib.exports'):
        assert _run(store.uri(key)) == 2

    assert _files(store) == before
    assert job.loaded == []


# --- the settings the job is built from -------------------------------------------

def test_export_settings_without_an_enabled_portal_is_none():
    assert export_settings([_config(), _config(BIOINDEX_EXPORT_STORE='local')]) is None
    assert export_settings([]) is None


def test_export_settings_reads_only_the_portals_that_export(tmp_path):
    settings = export_settings([
        _config(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local',
                BIOINDEX_EXPORT_LOCAL_DIR=str(tmp_path), BIOINDEX_EXPORT_PREFIX='exp'),
        _config(BIOINDEX_EXPORT_STORE='s3', BIOINDEX_EXPORT_PREFIX='other'),
    ])

    assert (settings.export_store, settings.export_local_dir, settings.export_prefix) == (
        'local', str(tmp_path), 'exp')
    assert set(vars(settings)) == set(exports._SETTINGS)


def test_export_settings_refuses_settings_that_differ(tmp_path):
    configs = [
        _config(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local', BIOINDEX_EXPORT_MAX_BYTES='1'),
        _config(BIOINDEX_EXPORTS_ENABLED='true', BIOINDEX_EXPORT_STORE='local', BIOINDEX_EXPORT_MAX_BYTES='2'),
    ]

    with pytest.raises(RuntimeError, match='export_max_bytes differs'):
        export_settings(configs)


def _write_config_dir(root):
    (root / 'envs').mkdir(parents=True)
    (root / 'portals').mkdir()
    (root / 'envs' / 'qa.yaml').write_text(
        'BIOINDEX_S3_BUCKET: test-bucket\nBIOINDEX_BIO_SCHEMA: testbio\n'
        'BIOINDEX_RDS_INSTANCE: test-instance\nBIOINDEX_RDS_USERNAME: user\nBIOINDEX_RDS_PASSWORD: pass\n'
        'BIOINDEX_EXPORT_STORE: local\n')
    for name in ('alpha', 'beta'):
        (root / 'portals' / f'{name}.yaml').write_text(
            f'name: {name}\nenvs:\n  qa:\n    BIOINDEX_EXPORTS_ENABLED: "true"\n')


@pytest.fixture
def config_dir(tmp_path, monkeypatch):
    root = tmp_path / 'configs'
    _write_config_dir(root)
    monkeypatch.setenv('BIOINDEX_CONFIG_DIR', str(root))
    monkeypatch.setenv('BIOINDEX_ENV', 'qa')
    return root


def test_job_configs_is_one_config_per_portal_and_connects_to_nothing(config_dir, monkeypatch):
    monkeypatch.setattr(exports, 'build_portal_context', MagicMock(side_effect=AssertionError('connected')))
    monkeypatch.setattr(exports, 'Config', MagicMock(side_effect=AssertionError('read the environment')))
    built = []
    monkeypatch.setattr(exports.Config, 'from_dict', lambda env: built.append(env) or SimpleNamespace(env=env),
                        raising=False)

    configs = exports.job_configs()

    assert [c.env['BIOINDEX_EXPORTS_ENABLED'] for c in configs] == ['true', 'true']
    assert all(env['BIOINDEX_EXPORT_STORE'] == 'local' for env in built)
    assert len(built) == 2


def test_job_configs_without_a_config_dir_is_the_process_environment(monkeypatch):
    monkeypatch.delenv('BIOINDEX_CONFIG_DIR', raising=False)
    monkeypatch.delenv('BIOINDEX_ENV', raising=False)
    sentinel = object()
    monkeypatch.setattr(exports, 'Config', lambda: sentinel)

    assert exports.job_configs() == [sentinel]


def test_job_context_is_the_named_portal_of_the_config_dir(config_dir, monkeypatch):
    built = []
    monkeypatch.setattr(exports, 'Config', MagicMock(side_effect=AssertionError('read the environment')))
    monkeypatch.setattr(exports.Config, 'from_dict', lambda env: SimpleNamespace(env=env), raising=False)
    monkeypatch.setattr(exports, 'build_portal_context',
                        lambda cfg, name: built.append((cfg, name)) or 'context')

    assert exports.load_job_context('beta') == 'context'

    (cfg, name), = built
    assert name == 'beta' and cfg.env['BIOINDEX_EXPORTS_ENABLED'] == 'true'


def test_job_context_of_a_portal_the_config_dir_lacks_is_an_error(config_dir, monkeypatch):
    monkeypatch.setattr(exports, 'build_portal_context', MagicMock(side_effect=AssertionError('connected')))

    with pytest.raises(RuntimeError, match="portal 'gamma'"):
        exports.load_job_context('gamma')


def test_job_context_without_a_config_dir_is_the_environment_under_the_spec_name(monkeypatch):
    monkeypatch.delenv('BIOINDEX_CONFIG_DIR', raising=False)
    monkeypatch.delenv('BIOINDEX_ENV', raising=False)
    sentinel = object()
    built = []
    monkeypatch.setattr(exports, 'Config', lambda: sentinel)
    monkeypatch.setattr(exports, 'build_portal_context',
                        lambda cfg, name: built.append((cfg, name)) or 'context')

    assert exports.load_job_context('local') == 'context'
    assert built == [(sentinel, 'local')]


# --- the whole path, through the service ------------------------------------------

class InProcessRunner:
    """
    Runs the job as the `bioindex export` command, in this process, the moment
    it is submitted. The subprocess a LocalRunner starts would build a real
    portal context and find no database; that path is covered by
    test_export_runner.py, so this stands in for it and runs everything else
    for real: the command, the job and the service's reading of what it left.
    """

    def __init__(self):
        self.results = {}

    def submit(self, spec_uri, export_id):
        result = CliRunner().invoke(cli, ['--env-file', '', 'export', '--spec', spec_uri])
        ref = f'in-process-{len(self.results)}'
        self.results[ref] = result
        return ref

    def status(self, job_ref):
        code = self.results[job_ref].exit_code
        return ('succeeded', None) if code == 0 else ('failed', f'exit {code}')

    def queued_count(self, stop_at):
        return 0


def test_local_round_trip(job, store):
    runner = InProcessRunner()
    service = ExportService(store, runner, LocalBudget(100 * GIB), PREFIX, 2 * GIB, 2, 600)
    spec = _spec(keys=None, fields=('g', 'n'), where=({'field': 'n', 'op': '<=', 'value': 5},))

    pending = service.request(job.ctx, 'gene-finder', None, ['g', 'n'], [{'field': 'n', 'op': '<=', 'value': 5}])

    assert pending == {'export_id': spec.export_id, 'status': 'pending'}
    result = runner.results['in-process-0']
    assert result.exit_code == 0, result.output

    ready = service.status(job.ctx, spec.export_id)

    assert ready['status'] == 'ready'
    assert ready['url'].startswith('file://')
    assert ready['rows'] == 5 and ready['fields'] == ['g', 'n']
    assert ready['preview'] == [{'g': g, 'n': n} for g, n in zip('abcde', range(1, 6))]
    with gzip.open(urllib.parse.urlparse(ready['url']).path, 'rb') as f:
        rows = [orjson.loads(line) for line in f.read().splitlines()]
    assert rows == [{'g': g, 'n': n} for g, n in zip('abcde', range(1, 6))]
    assert ready['bytes'] == store.size(_keys(spec).data('gene-finder'))

    # asking again is a cache hit: no second job
    assert service.request(job.ctx, 'gene-finder', None, ['g', 'n'],
                           [{'field': 'n', 'op': '<=', 'value': 5}])['status'] == 'ready'
    assert len(runner.results) == 1
