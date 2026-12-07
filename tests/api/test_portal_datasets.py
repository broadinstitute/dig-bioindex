"""
/datasets and /phenotypes answer from `lib.portal_meta` now, so that an agent
tool can ask the same questions without importing the web layer. These pin the
two routes' responses to what they were when the queries lived here.
"""
import datetime
import types

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from bioindex.api import portal as portal_api
from bioindex.lib.portal_context import PortalContext
from bioindex.lib.portal_registry import init_registry
from bioindex.middleware.portal import PortalResolveMiddleware

# name, description, group, dichotomous
PHENOTYPES = [
    ('T2D', 'Type 2 diabetes', 'diabetes', 1),
    ('BMI', 'Body mass index', 'anthropometric', 0),
]

# name, description, community, phenotypes, ancestry, ancestry_name, tech,
# subjects, access, new, pmid, added
DATASETS = [
    ('DIAGRAM', 'A T2D study', 'open', 'T2D,BMI', 'EU', 'European', 'GWAS', 1000, 'open', 1, 123,
     datetime.datetime(2024, 5, 6, 7, 8, 9)),
    ('Orphan', 'No phenotype in the portal', 'open', 'GOUT', 'EU', 'European', 'GWAS', 10, 'open', 0, None,
     datetime.datetime(2020, 1, 2)),
]


class _Result:
    def __init__(self, rows):
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def __iter__(self):
        return iter(self.rows)


class _Conn:
    def __init__(self):
        self.queries = []

    def execute(self, statement, params=None):
        sql = str(statement)
        self.queries.append((sql, params))

        if 'DiseaseGroups' in sql:
            return _Result([('diabetes', None, None)] if params['name'] == 't2d' else [])

        if 'FROM Datasets' in sql:
            return _Result(DATASETS)

        return _Result([row for row in PHENOTYPES if params is None or row[2] in params.values()])

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def conn():
    return _Conn()


@pytest.fixture
def client(conn):
    engine = types.SimpleNamespace(connect=lambda: conn)
    ctx = PortalContext(
        name='p',
        config=types.SimpleNamespace(s3_bucket='b', s3_path=lambda k: k),
        engine=object(), indexes={}, portal=engine)
    init_registry([ctx])

    app = FastAPI()
    app.add_middleware(PortalResolveMiddleware, reserved_prefixes=('health',))
    app.include_router(portal_api.router, prefix='/api/portal')
    return TestClient(app)


def test_datasets_route_keeps_its_envelope_and_filters_by_phenotype(client):
    resp = client.get('/p/api/portal/datasets')

    assert resp.status_code == 200
    body = resp.json()
    assert set(body) == {'profile', 'data', 'count', 'nonce'}
    assert set(body['profile']) == {'query'}
    assert isinstance(body['profile']['query'], float)
    assert body['count'] == 1
    assert body['data'] == [{
        'name': 'DIAGRAM',
        'description': 'A T2D study',
        'community': 'open',
        # GOUT is no phenotype of this portal, so a dataset listing only that is dropped
        'phenotypes': ['T2D', 'BMI'],
        'ancestry': 'EU',
        'ancestry_name': 'European',
        'tech': 'GWAS',
        'subjects': 1000,
        'access': 'open',
        'new': True,
        'pmid': 123,
        'added': '2024-05-06T07:08:09',
    }]
    assert resp.headers['etag']
    assert resp.headers['cache-control'] == 'public, max-age=300, must-revalidate'


def test_datasets_route_for_a_group_only_lists_that_groups_phenotypes(client):
    resp = client.get('/p/api/portal/datasets?q=t2d')

    assert resp.status_code == 200
    assert [d['phenotypes'] for d in resp.json()['data']] == [['T2D']]


def test_datasets_route_for_an_unknown_group_is_empty(client):
    resp = client.get('/p/api/portal/datasets?q=nope')

    assert resp.status_code == 200
    assert resp.json()['data'] == []
    assert resp.json()['count'] == 0


def test_phenotypes_route_keeps_its_envelope(client):
    resp = client.get('/p/api/portal/phenotypes')

    assert resp.status_code == 200
    body = resp.json()
    assert set(body) == {'profile', 'data', 'count', 'nonce'}
    assert body['count'] == 2
    assert body['data'][0] == {
        'name': 'T2D', 'description': 'Type 2 diabetes', 'group': 'diabetes', 'dichotomous': 1}


def test_the_routes_still_resolve_the_queries_through_this_module(client, monkeypatch):
    # tests and callers swap the query on `portal_api`; the routes must look it
    # up there rather than hold their own reference to the library function
    seen = []

    def fake_datasets(portal, q=None):
        seen.append(q)
        return [{'name': 'X'}], 0.25

    monkeypatch.setattr(portal_api, 'query_datasets', fake_datasets)

    resp = client.get('/p/api/portal/datasets?q=t2d')

    assert seen == ['t2d']
    assert resp.json()['data'] == [{'name': 'X'}]
    assert resp.json()['count'] == 1
    assert resp.json()['profile'] == {'query': 0.25}
