"""
FastAPI deprecated its ORJSONResponse in 0.13x. It still works, but it warns
each time one is made, and Python's once-per-location rule does not hold
it back: any warnings.catch_warnings block resets that bookkeeping, and
botocore and SQLAlchemy enter one on most requests. QA logged the warning
on nearly every response. bioindex has its own class, rendering exactly as
FastAPI's did.
"""
import os
import pathlib
import warnings

import orjson
from fastapi.testclient import TestClient

os.environ.setdefault("BIOINDEX_TOKEN_SIGNING_KEY", "00" * 32)

import bioindex  # noqa: E402
import bioindex.server as server  # noqa: E402
from bioindex.api.responses import ORJSONResponse  # noqa: E402


def test_it_renders_as_fastapis_did():
    content = {'b': [1, 2.5, None], 'a': {'nested': True}, 3: 'non-str key', 'u': 'é'}

    expected = orjson.dumps(content, option=orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY)

    assert ORJSONResponse(content).body == expected


def test_it_is_json():
    assert ORJSONResponse({'a': 1}).headers['content-type'] == 'application/json'


def test_a_request_logs_no_deprecation_warning_however_often_it_runs():
    client = TestClient(server.app)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')

        for _ in range(3):
            assert client.get('/health').status_code == 200

    assert [str(w.message) for w in caught if 'ORJSONResponse' in str(w.message)] == []


def test_nothing_uses_fastapis_deprecated_class():
    root = pathlib.Path(bioindex.__file__).parent

    fastapis = ('fastapi.responses.ORJSONResponse', 'from fastapi.responses import ORJSONResponse')

    users = [
        str(path.relative_to(root))
        for path in root.rglob('*.py')
        if any(form in path.read_text() for form in fastapis)
    ]

    assert users == []
