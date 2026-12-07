"""
The export stores decide what a reader may ever see of an export. A claim has
to be won exactly once, and a data file must appear whole or not at all - a
half-written export that looks finished would be served to a user as the
answer. These pin both, and the S3 error mapping that keeps "someone else got
there first" apart from "we cannot reach the bucket".
"""
import datetime
import gc
import io
import os
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import boto3
import botocore.config
import botocore.exceptions
import botocore.response
import orjson
import pytest
from botocore.stub import Stubber

from bioindex.lib import export_store
from bioindex.lib.export_store import ExportStore, LocalExportStore, S3ExportStore, make_store

KEY = 'exports/portal/abc123/spec.json'
DATA_KEY = 'exports/portal/abc123/Variant.jsonl.gz'


@pytest.fixture
def local(tmp_path):
    return LocalExportStore(str(tmp_path / 'store'))


@pytest.fixture
def s3():
    # signs like the store's own default client (SigV4), so the presigned url
    # carries an X-Amz-Expires to assert the ttl against
    client = boto3.client(
        's3',
        region_name='us-east-1',
        aws_access_key_id='testing',
        aws_secret_access_key='testing',
        config=botocore.config.Config(signature_version='s3v4'),
    )
    with Stubber(client) as stubber:
        yield S3ExportStore('the-bucket', client), stubber, client


def _files(directory):
    return sorted(
        os.path.join(root, name)
        for root, _, names in os.walk(directory)
        for name in names
    )


# --- local store -----------------------------------------------------------

def test_exclusive_create_once(local):
    assert local.create_json_exclusive(KEY, {'by': 'first'}) is True
    assert local.create_json_exclusive(KEY, {'by': 'second'}) is False

    # the loser must not have disturbed the winner's claim
    assert local.read_json(KEY) == {'by': 'first'}


def test_exclusive_create_leaves_no_temp_files_in_either_outcome(local, tmp_path):
    assert local.create_json_exclusive(KEY, {'by': 'first'}) is True
    assert [os.path.basename(f) for f in _files(tmp_path)] == ['spec.json']

    assert local.create_json_exclusive(KEY, {'by': 'second'}) is False
    assert [os.path.basename(f) for f in _files(tmp_path)] == ['spec.json']


def test_exclusive_create_of_an_existing_key_leaves_its_content_untouched(local, tmp_path):
    local.write_json(KEY, {'by': 'earlier', 'rows': [1, 2, 3]})
    before = (tmp_path / 'store' / KEY).read_bytes()

    assert local.create_json_exclusive(KEY, {'by': 'late'}) is False

    assert (tmp_path / 'store' / KEY).read_bytes() == before


def test_exclusive_create_never_shows_a_partial_claim(local, monkeypatch):
    # the claim is linked into place already complete, so a reader that loses
    # the race can never parse half of it
    seen = []
    real_link = os.link

    def watching_link(src, dst):
        with open(src, 'rb') as f:
            seen.append((os.path.exists(dst), orjson.loads(f.read())))
        real_link(src, dst)

    monkeypatch.setattr(os, 'link', watching_link)

    assert local.create_json_exclusive(KEY, {'by': 'first', 'rows': 3}) is True

    assert seen == [(False, {'by': 'first', 'rows': 3})]


def test_exclusive_create_failure_to_place_the_claim_propagates_and_cleans_up(local, tmp_path, monkeypatch):
    def refuse(src, dst):
        raise PermissionError('links not allowed here')

    monkeypatch.setattr(os, 'link', refuse)

    with pytest.raises(PermissionError):
        local.create_json_exclusive(KEY, {'by': 'first'})

    assert local.exists(KEY) is False
    assert _files(tmp_path) == []


def test_write_json_round_trips_and_replaces(local):
    local.write_json(KEY, {'state': 'running'})
    local.write_json(KEY, {'state': 'done', 'rows': 3})

    assert local.read_json(KEY) == {'state': 'done', 'rows': 3}


def test_write_json_leaves_no_temp_files(local, tmp_path):
    local.write_json(KEY, {'a': 1})

    assert [os.path.basename(f) for f in _files(tmp_path)] == ['spec.json']


def test_writer_publishes_only_on_clean_close(local):
    with pytest.raises(RuntimeError):
        with local.open_writer(DATA_KEY) as f:
            f.write(b'half of the rows')
            raise RuntimeError('job died')

    assert local.exists(DATA_KEY) is False


def test_writer_failure_leaves_no_temp_file(local, tmp_path):
    with pytest.raises(RuntimeError):
        with local.open_writer(DATA_KEY) as f:
            f.write(b'half of the rows')
            raise RuntimeError('job died')

    assert _files(tmp_path) == []


def test_writer_is_invisible_until_it_closes(local):
    with local.open_writer(DATA_KEY) as f:
        f.write(b'rows')
        f.flush()
        assert local.exists(DATA_KEY) is False

    assert local.exists(DATA_KEY) is True


def test_writer_publishes_on_plain_close(local, tmp_path):
    f = local.open_writer(DATA_KEY)
    f.write(b'all the rows')
    f.close()

    assert (tmp_path / 'store' / DATA_KEY).read_bytes() == b'all the rows'
    assert local.size(DATA_KEY) == len(b'all the rows')


def test_writer_creates_missing_parent_directories(local, tmp_path):
    with local.open_writer('a/b/c/d.bin') as f:
        f.write(b'x')

    assert (tmp_path / 'store' / 'a' / 'b' / 'c' / 'd.bin').read_bytes() == b'x'


def test_writer_second_close_is_a_no_op(local, monkeypatch):
    replaced = []
    real_replace = os.replace
    monkeypatch.setattr(os, 'replace', lambda src, dst: (replaced.append(dst), real_replace(src, dst)))

    f = local.open_writer(DATA_KEY)
    f.write(b'rows')
    f.close()
    f.close()

    assert len(replaced) == 1
    assert f.closed


def test_writer_context_exit_after_close_does_not_publish_twice(local, monkeypatch):
    replaced = []
    real_replace = os.replace
    monkeypatch.setattr(os, 'replace', lambda src, dst: (replaced.append(dst), real_replace(src, dst)))

    with local.open_writer(DATA_KEY) as f:
        f.write(b'rows')
        f.close()

    assert len(replaced) == 1


def test_writer_write_after_close_fails(local):
    f = local.open_writer(DATA_KEY)
    f.close()

    with pytest.raises(ValueError):
        f.write(b'late')


def test_writer_that_is_abandoned_publishes_nothing(local, tmp_path):
    # an unclosed writer is a crashed job, not a finished export; letting the
    # garbage collector close() it would publish whatever happened to be written
    f = local.open_writer(DATA_KEY)
    f.write(b'half of the rows')
    del f
    gc.collect()

    assert local.exists(DATA_KEY) is False
    assert _files(tmp_path) == []


def test_writer_publish_failure_leaves_no_temp_file(local, tmp_path, monkeypatch):
    def refuse(src, dst):
        raise OSError('disk went away')

    monkeypatch.setattr(os, 'replace', refuse)

    with pytest.raises(OSError, match='disk went away'):
        with local.open_writer(DATA_KEY) as f:
            f.write(b'rows')

    assert local.exists(DATA_KEY) is False
    assert _files(tmp_path) == []


def test_writer_works_under_gzip(local):
    # the export job streams a GzipFile into this, so it must behave as a file
    import gzip

    with local.open_writer(DATA_KEY) as raw:
        with gzip.GzipFile(fileobj=raw, mode='wb') as gz:
            gz.write(b'{"a": 1}\n')

    with gzip.open(local.uri(DATA_KEY), 'rb') as back:
        assert back.read() == b'{"a": 1}\n'


def test_signed_url_ttl(local, tmp_path):
    local.write_json(KEY, {})
    before = datetime.datetime.now(datetime.timezone.utc)

    url, expires_at = local.signed_url(KEY, 600)

    assert url == f'file://{tmp_path}/store/{KEY}'
    assert expires_at.tzinfo is not None and expires_at.utcoffset() == datetime.timedelta(0)
    assert (expires_at - before).total_seconds() == pytest.approx(600, abs=5)


def test_local_exists_and_read_json_on_a_missing_key(local):
    assert local.exists(KEY) is False
    assert local.read_json(KEY) is None


def test_local_delete_removes_and_tolerates_a_missing_key(local):
    local.delete(KEY)  # nothing there yet

    local.write_json(KEY, {})
    local.delete(KEY)

    assert local.exists(KEY) is False
    local.delete(KEY)


def test_local_size(local):
    local.write_json(KEY, {'a': 1})

    assert local.size(KEY) == len(orjson.dumps({'a': 1}))


def test_local_size_of_a_missing_key(local):
    with pytest.raises(FileNotFoundError):
        local.size(KEY)


def test_local_uri_round_trip(local, tmp_path):
    uri = local.uri(KEY)

    assert uri == str(tmp_path / 'store' / KEY)
    assert local.key_from_uri(uri) == KEY


@pytest.mark.parametrize('key', ['../escape', 'a/../../escape', 'a/b/..', '/etc/passwd', ''])
def test_local_rejects_keys_that_could_leave_the_root(local, tmp_path, key):
    # keys come from internal ids, but nothing downstream should depend on that
    for call in (
        lambda: local.exists(key),
        lambda: local.read_json(key),
        lambda: local.write_json(key, {}),
        lambda: local.create_json_exclusive(key, {}),
        lambda: local.delete(key),
        lambda: local.size(key),
        lambda: local.open_writer(key),
        lambda: local.signed_url(key, 60),
        lambda: local.uri(key),
    ):
        with pytest.raises(ValueError):
            call()

    assert not (tmp_path / 'escape').exists()
    assert _files(tmp_path) == []


@pytest.mark.parametrize('uri', ['/etc/passwd', '../outside', 'relative/path.json'])
def test_local_key_from_uri_rejects_paths_outside_the_root(local, tmp_path, uri):
    with pytest.raises(ValueError):
        local.key_from_uri(uri)


def test_local_key_from_uri_rejects_dot_dot_that_resolves_outside(local, tmp_path):
    with pytest.raises(ValueError):
        local.key_from_uri(str(tmp_path / 'store' / 'a' / '..' / '..' / 'outside'))


def test_local_key_from_uri_rejects_the_root_itself(local, tmp_path):
    with pytest.raises(ValueError):
        local.key_from_uri(str(tmp_path / 'store'))


def test_local_key_from_uri_keeps_dot_dot_prefixed_names(local, tmp_path):
    # '..data' is a legitimate file name, not a traversal
    assert local.key_from_uri(str(tmp_path / 'store' / '..data' / 'x')) == '..data/x'


def test_local_exclusive_create_of_unserialisable_content_claims_nothing(local, tmp_path):
    # an empty claim file would block every retry forever; the content is
    # serialised before anything touches the store
    with pytest.raises(TypeError):
        local.create_json_exclusive(KEY, object())

    assert local.exists(KEY) is False
    assert _files(tmp_path) == []


# --- s3 store --------------------------------------------------------------

def _client_error(stubber, method, code, status, **expected):
    stubber.add_client_error(
        method,
        service_error_code=code,
        service_message='testing',
        http_status_code=status,
        expected_params=expected or None,
    )


def test_s3_exclusive_create_sends_if_none_match(s3):
    store, stubber, _ = s3
    stubber.add_response(
        'put_object',
        {},
        {
            'Bucket': 'the-bucket',
            'Key': KEY,
            'Body': orjson.dumps({'by': 'me'}),
            'ContentType': 'application/json',
            'IfNoneMatch': '*',
        },
    )

    assert store.create_json_exclusive(KEY, {'by': 'me'}) is True
    stubber.assert_no_pending_responses()


def test_s3_exclusive_create_lost_race(s3):
    store, stubber, _ = s3
    _client_error(stubber, 'put_object', 'PreconditionFailed', 412)

    assert store.create_json_exclusive(KEY, {'by': 'me'}) is False


def test_s3_exclusive_create_concurrent_conditional_write_is_a_lost_race(s3):
    # S3 answers 409 while another conditional write to the key is in flight;
    # that writer holds the claim, so we have not won it
    store, stubber, _ = s3
    _client_error(stubber, 'put_object', 'ConditionalRequestConflict', 409)

    assert store.create_json_exclusive(KEY, {'by': 'me'}) is False


@pytest.mark.parametrize('code,status', [('AccessDenied', 403), ('SlowDown', 503), ('NoSuchBucket', 404)])
def test_s3_exclusive_create_does_not_swallow_other_errors(s3, code, status):
    # treating a permissions failure as "someone else has it" would hang the
    # request forever on an export nobody is building
    store, stubber, _ = s3
    _client_error(stubber, 'put_object', code, status)

    with pytest.raises(botocore.exceptions.ClientError) as raised:
        store.create_json_exclusive(KEY, {})

    assert raised.value.response['Error']['Code'] == code


def test_s3_write_json_overwrites_with_a_json_content_type(s3):
    store, stubber, _ = s3
    stubber.add_response(
        'put_object',
        {},
        {
            'Bucket': 'the-bucket',
            'Key': KEY,
            'Body': orjson.dumps({'state': 'done'}),
            'ContentType': 'application/json',
        },
    )

    store.write_json(KEY, {'state': 'done'})

    stubber.assert_no_pending_responses()


def _body(data: bytes):
    return botocore.response.StreamingBody(io.BytesIO(data), len(data))


def test_s3_read_json(s3):
    store, stubber, _ = s3
    stubber.add_response(
        'get_object',
        {'Body': _body(orjson.dumps({'rows': 7}))},
        {'Bucket': 'the-bucket', 'Key': KEY},
    )

    assert store.read_json(KEY) == {'rows': 7}


@pytest.mark.parametrize('code', ['NoSuchKey', '404', 'NotFound'])
def test_s3_read_json_on_a_missing_key(s3, code):
    store, stubber, _ = s3
    _client_error(stubber, 'get_object', code, 404)

    assert store.read_json(KEY) is None


def test_s3_read_json_does_not_hide_a_permissions_failure(s3):
    store, stubber, _ = s3
    _client_error(stubber, 'get_object', 'AccessDenied', 403)

    with pytest.raises(botocore.exceptions.ClientError):
        store.read_json(KEY)


def test_s3_exists(s3):
    store, stubber, _ = s3
    stubber.add_response('head_object', {'ContentLength': 1}, {'Bucket': 'the-bucket', 'Key': KEY})

    assert store.exists(KEY) is True


@pytest.mark.parametrize('code', ['404', 'NoSuchKey', 'NotFound'])
def test_s3_exists_on_a_missing_key(s3, code):
    store, stubber, _ = s3
    _client_error(stubber, 'head_object', code, 404)

    assert store.exists(KEY) is False


@pytest.mark.parametrize('code,status', [('403', 403), ('AccessDenied', 403), ('InternalError', 500)])
def test_s3_exists_does_not_hide_other_failures(s3, code, status):
    store, stubber, _ = s3
    _client_error(stubber, 'head_object', code, status)

    with pytest.raises(botocore.exceptions.ClientError):
        store.exists(KEY)


def test_s3_size(s3):
    store, stubber, _ = s3
    stubber.add_response('head_object', {'ContentLength': 12345}, {'Bucket': 'the-bucket', 'Key': DATA_KEY})

    assert store.size(DATA_KEY) == 12345


def test_s3_size_of_a_missing_key(s3):
    store, stubber, _ = s3
    _client_error(stubber, 'head_object', '404', 404)

    with pytest.raises(FileNotFoundError):
        store.size(DATA_KEY)


def test_s3_size_does_not_hide_other_failures(s3):
    store, stubber, _ = s3
    _client_error(stubber, 'head_object', '403', 403)

    with pytest.raises(botocore.exceptions.ClientError):
        store.size(DATA_KEY)


def test_s3_delete(s3):
    store, stubber, _ = s3
    # S3 answers a delete of an absent key with success, which is what makes
    # a repeated delete safe
    stubber.add_response('delete_object', {}, {'Bucket': 'the-bucket', 'Key': KEY})

    store.delete(KEY)

    stubber.assert_no_pending_responses()


def test_s3_writer_uploads_on_close(s3, tmp_path, monkeypatch):
    store, _, client = s3
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    uploaded = []

    def fake_upload(**kwargs):
        # the file must be complete, and still there, at the moment of upload
        with open(kwargs['Filename'], 'rb') as f:
            uploaded.append((kwargs['Bucket'], kwargs['Key'], f.read(), kwargs.get('ExtraArgs')))

    client.upload_file = MagicMock(side_effect=fake_upload)

    with store.open_writer(DATA_KEY) as f:
        f.write(b'all ')
        f.write(b'the rows')
        client.upload_file.assert_not_called()

    client.upload_file.assert_called_once()
    assert uploaded == [('the-bucket', DATA_KEY, b'all the rows', {'ContentType': 'application/gzip'})]
    assert _files(tmp_path) == []


def test_s3_gz_upload_is_not_marked_content_encoding_gzip(s3):
    # ContentEncoding would make a browser decompress the download on the way in,
    # handing the user the jsonl instead of the .gz they asked for
    store, _, client = s3
    client.upload_file = MagicMock()

    with store.open_writer(DATA_KEY) as f:
        f.write(b'rows')

    assert 'ContentEncoding' not in client.upload_file.call_args.kwargs['ExtraArgs']


def test_s3_upload_of_a_non_gz_key_sets_no_content_type(s3):
    store, _, client = s3
    client.upload_file = MagicMock()

    with store.open_writer('exports/portal/abc123/notes.txt') as f:
        f.write(b'rows')

    assert client.upload_file.call_args.kwargs.get('ExtraArgs') is None


def test_s3_writer_uploads_on_plain_close(s3):
    store, _, client = s3
    client.upload_file = MagicMock()

    f = store.open_writer(DATA_KEY)
    f.write(b'rows')
    f.close()

    client.upload_file.assert_called_once()
    assert client.upload_file.call_args.kwargs['Key'] == DATA_KEY


def test_s3_writer_second_close_uploads_once(s3):
    store, _, client = s3
    client.upload_file = MagicMock()

    with store.open_writer(DATA_KEY) as f:
        f.write(b'rows')
        f.close()
    f.close()

    client.upload_file.assert_called_once()


def test_s3_writer_uploads_nothing_on_an_exception(s3, tmp_path, monkeypatch):
    store, _, client = s3
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    client.upload_file = MagicMock()

    with pytest.raises(RuntimeError):
        with store.open_writer(DATA_KEY) as f:
            f.write(b'half of the rows')
            raise RuntimeError('job died')

    client.upload_file.assert_not_called()
    assert _files(tmp_path) == []


def test_s3_writer_that_is_abandoned_uploads_nothing(s3, tmp_path, monkeypatch):
    store, _, client = s3
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    client.upload_file = MagicMock()

    f = store.open_writer(DATA_KEY)
    f.write(b'half of the rows')
    del f
    gc.collect()

    client.upload_file.assert_not_called()
    assert _files(tmp_path) == []


def test_s3_writer_upload_failure_leaves_no_temp_file_and_propagates(s3, tmp_path, monkeypatch):
    store, _, client = s3
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    client.upload_file = MagicMock(side_effect=botocore.exceptions.EndpointConnectionError(endpoint_url='x'))

    with pytest.raises(botocore.exceptions.EndpointConnectionError):
        with store.open_writer(DATA_KEY) as f:
            f.write(b'rows')

    client.upload_file.assert_called_once()
    assert _files(tmp_path) == []


def test_s3_signed_url_ttl(s3):
    store, _, _ = s3
    before = datetime.datetime.now(datetime.timezone.utc)

    url, expires_at = store.signed_url(DATA_KEY, 900)

    parsed = urlparse(url)
    assert parsed.path.endswith(f'/{DATA_KEY}')
    assert 'the-bucket' in url
    assert parse_qs(parsed.query)['X-Amz-Expires'] == ['900']
    assert expires_at.tzinfo is not None and expires_at.utcoffset() == datetime.timedelta(0)
    assert (expires_at - before).total_seconds() == pytest.approx(900, abs=5)


def test_s3_uri_round_trip(s3):
    store, _, _ = s3

    assert store.uri(KEY) == f's3://the-bucket/{KEY}'
    assert store.key_from_uri(store.uri(KEY)) == KEY


@pytest.mark.parametrize('uri', ['s3://other-bucket/x/y.json', 'https://the-bucket/x', 's3://the-bucket/', 'x/y.json'])
def test_s3_key_from_uri_rejects_other_locations(s3, uri):
    store, _, _ = s3

    with pytest.raises(ValueError):
        store.key_from_uri(uri)


def test_s3_default_client_is_built_when_none_is_given(monkeypatch):
    built = []
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **k: built.append((a, k)) or 'a-client')

    store = S3ExportStore('the-bucket')

    assert [args for args, _ in built] == [('s3',)]
    assert built[0][1]['config'].signature_version == 's3v4'
    assert store._client == 'a-client'


def test_s3_default_client_signs_with_sigv4(monkeypatch):
    # a default client mints legacy SigV2 presigned urls, which S3 refuses for
    # SSE-KMS objects and newer regions; nothing here touches the network
    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    monkeypatch.setenv('AWS_ACCESS_KEY_ID', 'testing')
    monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', 'testing')

    store = S3ExportStore('the-bucket')
    url, _ = store.signed_url(DATA_KEY, 900)

    assert store._client.meta.config.signature_version == 's3v4'
    assert parse_qs(urlparse(url).query)['X-Amz-Expires'] == ['900']


# --- protocol and factory --------------------------------------------------

def test_both_stores_satisfy_the_protocol(local, s3):
    assert isinstance(local, ExportStore)
    assert isinstance(s3[0], ExportStore)


def _settings(**overrides):
    values = dict(
        export_store=None,
        export_bucket=None,
        export_prefix='exports',
        export_local_dir=None,
        export_url_ttl=3600,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_make_store_disabled():
    assert make_store(_settings()) is None


def test_make_store_treats_an_empty_setting_as_disabled():
    assert make_store(_settings(export_store='')) is None


def test_make_store_local(tmp_path):
    store = make_store(_settings(export_store='local', export_local_dir=str(tmp_path)))

    assert isinstance(store, LocalExportStore)
    store.write_json(KEY, {'ok': True})
    assert (tmp_path / KEY).exists()


def test_make_store_s3(monkeypatch):
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **k: 'a-client')

    store = make_store(_settings(export_store='s3', export_bucket='the-bucket'))

    assert isinstance(store, S3ExportStore)
    assert store.uri('k') == 's3://the-bucket/k'


def test_make_store_unknown_kind_names_the_allowed_ones():
    with pytest.raises(ValueError) as raised:
        make_store(_settings(export_store='gcs'))

    message = str(raised.value)
    assert "'gcs'" in message
    for allowed in ('local', 's3', 'cloudfront'):
        assert allowed in message


def test_make_store_s3_needs_a_bucket():
    with pytest.raises(ValueError, match='BIOINDEX_EXPORT_BUCKET'):
        make_store(_settings(export_store='s3'))


def test_make_store_local_needs_a_directory():
    with pytest.raises(ValueError, match='BIOINDEX_EXPORT_LOCAL_DIR'):
        make_store(_settings(export_store='local'))


def test_make_store_cloudfront_is_not_available_yet():
    with pytest.raises(ValueError, match="export store 'cloudfront' is not available yet"):
        make_store(_settings(export_store='cloudfront', export_bucket='the-bucket'))
