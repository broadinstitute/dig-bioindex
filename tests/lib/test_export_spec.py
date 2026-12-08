import dataclasses

import orjson
import pytest
from unittest.mock import patch

from bioindex.lib.agent_tools import restrictions_fingerprint
from bioindex.lib.config import Config
from bioindex.lib.exports import ExportKeys, ExportSpec

MINIMAL = {
    'BIOINDEX_S3_BUCKET': 'test-bucket',
    'BIOINDEX_RDS_INSTANCE': 'test-instance',
    'BIOINDEX_RDS_USERNAME': 'user',
    'BIOINDEX_RDS_PASSWORD': 'pass',
    'BIOINDEX_BIO_SCHEMA': 'testbio',
}


def _make(extra=None):
    d = dict(MINIMAL)
    if extra:
        d.update(extra)
    with patch('bioindex.lib.config.describe_rds_instance', return_value={'host': 'h', 'port': 3306, 'name': 'test-instance'}):
        return Config.from_dict(d)


# the fingerprint of no restrictions at all
UNRESTRICTED = restrictions_fingerprint(None)


def _spec(**changes):
    base = dict(portal='main', index='gene-finder', arity=1, keys=('PCSK9',), fields=('gene', 'pValue'),
                where=({'field': 'pValue', 'op': '<', 'value': 0.05},), generation='g1',
                restrictions=UNRESTRICTED)
    base.update(changes)
    return ExportSpec(**base)


def test_export_id_is_stable():
    a, b = _spec(), _spec()
    assert a.export_id == b.export_id
    assert len(a.export_id) == 24
    int(a.export_id, 16)


def test_export_id_layout_is_pinned():
    # the id names a cached file, so changing how it is derived orphans every
    # existing export; this value was computed independently with stdlib json,
    # with the restrictions fingerprint appended to the identity list
    assert UNRESTRICTED == '4f53cda18c2baa0c'
    assert _spec().export_id == '5d3e7623e45510e78565a623'


def test_export_id_changes_with_generation():
    assert _spec(generation='g1').export_id != _spec(generation='g2').export_id


def test_export_id_changes_with_restrictions():
    # a keyword restricted without a rebuild must not keep serving a file made before it
    restricted = restrictions_fingerprint({'phenotype': {'secret'}})
    assert _spec(restrictions=UNRESTRICTED).export_id != _spec(restrictions=restricted).export_id


def test_export_id_does_not_join_keys():
    assert _spec(keys=('a,b',)).export_id != _spec(keys=('a', 'b')).export_id


def test_key_order_is_significant():
    assert _spec(keys=('a', 'b')).export_id != _spec(keys=('b', 'a')).export_id


def test_none_and_empty_are_different_exports():
    # keys=None is a whole-index export; it must never share a file with a keyed one
    assert _spec(keys=None).export_id != _spec(keys=()).export_id
    assert _spec(fields=None).export_id != _spec(fields=()).export_id
    assert _spec(where=None).export_id != _spec(where=()).export_id


def test_where_order_is_significant_but_key_order_inside_a_clause_is_not():
    one = {'field': 'a', 'op': '=', 'value': 1}
    two = {'field': 'b', 'op': '=', 'value': 2}
    reordered = {'value': 1, 'op': '=', 'field': 'a'}
    assert _spec(where=(one, two)).export_id == _spec(where=(reordered, two)).export_id
    assert _spec(where=(one, two)).export_id != _spec(where=(two, one)).export_id


def test_format_is_part_of_the_identity():
    assert _spec().export_id != _spec(format='csv.gz').export_id


def test_spec_round_trips_json():
    spec = _spec(keys=('a', 'b'), restrictions=restrictions_fingerprint({'g': {'x'}}))
    wire = orjson.loads(orjson.dumps(spec.to_json()))
    back = ExportSpec.from_json(wire)
    assert wire['restrictions'] == spec.restrictions
    assert back == spec
    assert back.export_id == spec.export_id
    assert isinstance(back.keys, tuple) and isinstance(back.fields, tuple)
    assert isinstance(back.where, tuple) and isinstance(back.where[0], dict)


def test_spec_round_trips_none_fields():
    spec = _spec(keys=None, fields=None, where=None)
    back = ExportSpec.from_json(orjson.loads(orjson.dumps(spec.to_json())))
    assert back == spec
    assert back.keys is None and back.fields is None and back.where is None


def test_to_json_emits_lists():
    wire = _spec().to_json()
    assert wire['keys'] == ['PCSK9']
    assert wire['fields'] == ['gene', 'pValue']
    assert isinstance(wire['where'], list)


def test_from_json_rejects_unknown_keys():
    wire = _spec().to_json()
    wire['extra'] = 1
    with pytest.raises(ValueError, match="extra"):
        ExportSpec.from_json(wire)


@pytest.mark.parametrize('field', ['generation', 'restrictions'])
def test_from_json_rejects_missing_keys(field):
    wire = _spec().to_json()
    del wire[field]
    with pytest.raises(ValueError, match=field):
        ExportSpec.from_json(wire)


def test_from_json_defaults_format():
    wire = _spec().to_json()
    del wire['format']
    assert ExportSpec.from_json(wire).format == 'jsonl.gz'


def test_spec_is_frozen():
    with pytest.raises(dataclasses.FrozenInstanceError):
        _spec().index = 'other'


def test_key_layout():
    k = ExportKeys('exports', 'main', 'abc')
    assert k.data('gene-finder') == 'exports/main/abc/gene-finder.jsonl.gz'
    assert k.spec == 'exports/main/abc/spec.json'
    assert k.manifest == 'exports/main/abc/manifest.json'
    assert k.error == 'exports/main/abc/error.json'


def test_export_defaults():
    c = _make()
    assert c.export_store is None
    assert c.export_bucket is None
    assert c.export_prefix == 'exports'
    assert c.export_local_dir is None
    assert c.export_url_ttl == 3600
    # unset, not local: an S3 store must name its runner, or web tasks would run exports
    assert c.export_runner is None
    assert c.export_job_queue is None
    assert c.export_job_definition is None
    assert c.export_max_bytes == 20 * 1024 ** 3
    assert c.export_max_queued == 20
    assert c.export_daily_bytes == 500 * 1024 ** 3
    assert c.export_budget_table is None
    assert c.export_cf_domain is None
    assert c.export_cf_key_id is None
    assert c.export_cf_private_key_secret is None


def test_export_settings_read_from_config():
    c = _make({
        'BIOINDEX_EXPORT_STORE': 's3',
        'BIOINDEX_EXPORT_BUCKET': 'b',
        'BIOINDEX_EXPORT_PREFIX': 'out',
        'BIOINDEX_EXPORT_LOCAL_DIR': '/data/exports',
        'BIOINDEX_EXPORT_URL_TTL': '600',
        'BIOINDEX_EXPORT_RUNNER': 'batch',
        'BIOINDEX_EXPORT_JOB_QUEUE': 'q',
        'BIOINDEX_EXPORT_JOB_DEFINITION': 'jd',
        'BIOINDEX_EXPORT_MAX_BYTES': '1024',
        'BIOINDEX_EXPORT_MAX_QUEUED': '3',
        'BIOINDEX_EXPORT_DAILY_BYTES': '2048',
        'BIOINDEX_EXPORT_BUDGET_TABLE': 'budget',
        'BIOINDEX_EXPORT_CF_DOMAIN': 'cdn.example.org',
        'BIOINDEX_EXPORT_CF_KEY_ID': 'K1',
        'BIOINDEX_EXPORT_CF_PRIVATE_KEY_SECRET': 'secret-name',
    })
    assert (c.export_store, c.export_bucket, c.export_prefix, c.export_local_dir) == ('s3', 'b', 'out', '/data/exports')
    assert (c.export_url_ttl, c.export_runner, c.export_job_queue, c.export_job_definition) == (600, 'batch', 'q', 'jd')
    assert (c.export_max_bytes, c.export_max_queued, c.export_daily_bytes, c.export_budget_table) == (1024, 3, 2048, 'budget')
    assert (c.export_cf_domain, c.export_cf_key_id, c.export_cf_private_key_secret) == ('cdn.example.org', 'K1', 'secret-name')
