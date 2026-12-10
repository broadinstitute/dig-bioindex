"""
The CloudFront store is the S3 store with one difference: a download link is a
CloudFront signed url, not an S3 presigned one. A signature CloudFront rejects
is only found out by a user whose download fails, so these check each signed url
against the public key the way CloudFront does. They also pin who needs the
private key: the web service signs, the export job never does and must not have
to be able to read the key.
"""
import base64
import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa

from bioindex.lib import export_store
from bioindex.lib.export_store import (CloudFrontExportStore, ExportStore, LocalExportStore, S3ExportStore,
                                       make_store)

DOMAIN = 'dxyz.cloudfront.net'
KEY_ID = 'KTEST'
SECRET_ID = 'the-key-secret'
KEY = 'exports/main/abc/gene-finder.jsonl.gz'

# a whole second plus a fraction, so the truncation to whole seconds shows
NOW = datetime.datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=datetime.timezone.utc)


def _pem(private_key, *, encryption=serialization.NoEncryption()):
    return private_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, encryption)


@pytest.fixture(scope='module')
def private_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(scope='module')
def public_key(private_key):
    return private_key.public_key()


@pytest.fixture(scope='module')
def pem(private_key):
    return _pem(private_key)


@pytest.fixture
def client():
    return MagicMock(name='s3-client')


@pytest.fixture
def store(pem, client):
    return CloudFrontExportStore('the-bucket', DOMAIN, KEY_ID, pem, client, clock=lambda: NOW)


def _verify(public_key, url):
    """Check the url's signature the way CloudFront does, over its canned policy."""
    resource, query = url.split('?')
    q = parse_qs(query)
    policy = ('{"Statement":[{"Resource":"%s","Condition":{"DateLessThan":{"AWS:EpochTime":%s}}}]}'
              % (resource, q['Expires'][0])).encode()
    # CloudFront's base64 swaps + = / for - _ ~
    sig = base64.b64decode(q['Signature'][0].replace('-', '+').replace('_', '=').replace('~', '/'))
    public_key.verify(sig, policy, padding.PKCS1v15(), hashes.SHA1())  # raises if wrong


# --- the signed url ----------------------------------------------------------

def test_signed_url_is_canned_policy_and_verifies(store, public_key):
    url, expires = store.signed_url(KEY, 3600)

    q = parse_qs(urlsplit(url).query)
    assert url.startswith('https://dxyz.cloudfront.net/exports/main/abc/gene-finder.jsonl.gz?')
    assert q['Key-Pair-Id'] == ['KTEST'] and int(q['Expires'][0]) == int(expires.timestamp())
    # a canned policy is the three params and no Policy param
    assert sorted(q) == ['Expires', 'Key-Pair-Id', 'Signature']
    _verify(public_key, url)


def test_signature_does_not_verify_against_another_key(store):
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048).public_key()
    url, _ = store.signed_url(KEY, 3600)

    with pytest.raises(InvalidSignature):
        _verify(other, url)


def test_signature_does_not_cover_a_different_resource(store, public_key):
    url, _ = store.signed_url(KEY, 3600)

    with pytest.raises(InvalidSignature):
        _verify(public_key, url.replace('abc', 'xyz'))


def test_expiry_is_the_clock_plus_ttl_in_whole_seconds(store):
    url, expires = store.signed_url(KEY, 900)

    # the microseconds go, so the reported expiry is what the url carries and
    # is never later than the ttl allows
    assert expires == datetime.datetime(2026, 1, 2, 3, 19, 5, tzinfo=datetime.timezone.utc)
    assert expires.utcoffset() == datetime.timedelta(0)
    assert parse_qs(urlsplit(url).query)['Expires'] == [str(int(expires.timestamp()))]
    assert expires <= NOW + datetime.timedelta(seconds=900)


def test_default_clock_is_now_in_utc(pem, client):
    store = CloudFrontExportStore('the-bucket', DOMAIN, KEY_ID, pem, client)

    before = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    url, expires = store.signed_url(KEY, 3600)
    after = datetime.datetime.now(datetime.timezone.utc)

    assert before + datetime.timedelta(seconds=3600) <= expires <= after + datetime.timedelta(seconds=3600)
    assert expires.tzinfo is not None
    assert int(parse_qs(urlsplit(url).query)['Expires'][0]) == int(expires.timestamp())


def test_a_key_that_needs_quoting_is_quoted_and_the_signature_covers_the_quoted_url(store, public_key):
    url, _ = store.signed_url('exports/main/a b+c/gene finder.jsonl.gz', 3600)

    path = urlsplit(url).path
    assert path == '/exports/main/a%20b%2Bc/gene%20finder.jsonl.gz'
    assert url.startswith(f'https://{DOMAIN}{path}?')
    _verify(public_key, url)


def test_signing_never_calls_s3(store, client):
    store.signed_url(KEY, 3600)

    assert client.mock_calls == []


def test_pem_may_be_text_or_bytes(pem, client, public_key):
    for given in (pem, pem.decode()):
        store = CloudFrontExportStore('the-bucket', DOMAIN, KEY_ID, given, client)
        _verify(public_key, store.signed_url(KEY, 3600)[0])


# --- a key that cannot sign fails at construction -----------------------------

@pytest.mark.parametrize('bad', [b'', b'not a key', b'-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n'])
def test_an_invalid_pem_raises_at_construction(bad, client):
    with pytest.raises(ValueError, match='private key'):
        CloudFrontExportStore('the-bucket', DOMAIN, KEY_ID, bad, client)


def test_an_encrypted_key_raises_at_construction(private_key, client):
    encrypted = _pem(private_key, encryption=serialization.BestAvailableEncryption(b'a passphrase'))

    with pytest.raises(ValueError, match='private key'):
        CloudFrontExportStore('the-bucket', DOMAIN, KEY_ID, encrypted, client)


def test_a_key_that_is_not_rsa_raises_at_construction(client):
    ec_pem = _pem(ec.generate_private_key(ec.SECP256R1()))

    with pytest.raises(ValueError, match='RSA'):
        CloudFrontExportStore('the-bucket', DOMAIN, KEY_ID, ec_pem, client)


# --- everything else is the S3 store ------------------------------------------

def test_the_object_uri_is_still_s3(store):
    # the export job reads and writes through s3, not through the distribution
    assert store.uri(KEY) == 's3://the-bucket/exports/main/abc/gene-finder.jsonl.gz'
    assert store.key_from_uri(store.uri(KEY)) == KEY


def test_object_operations_go_to_the_bucket(store, client):
    store.delete(KEY)

    client.delete_object.assert_called_once_with(Bucket='the-bucket', Key=KEY)


def test_it_satisfies_the_protocol_and_is_an_s3_store(store):
    assert isinstance(store, ExportStore)
    assert isinstance(store, S3ExportStore)


# --- the factory ----------------------------------------------------------------

def _settings(**overrides):
    values = dict(
        export_store='cloudfront',
        export_bucket='the-bucket',
        export_prefix='exports',
        export_local_dir=None,
        export_url_ttl=3600,
        export_cf_domain=DOMAIN,
        export_cf_key_id=KEY_ID,
        export_cf_private_key_secret=SECRET_ID,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


@pytest.fixture
def secret(monkeypatch, pem):
    lookup = MagicMock(return_value={'private_key': pem.decode()})
    monkeypatch.setattr(export_store.aws, 'secret_lookup', lookup)
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **k: MagicMock(name='s3-client'))
    return lookup


def test_make_store_cloudfront_reads_secret(secret, public_key):
    store = make_store(_settings())

    assert isinstance(store, CloudFrontExportStore)
    secret.assert_called_once_with(SECRET_ID)
    assert store.uri('k') == 's3://the-bucket/k'
    url, _ = store.signed_url(KEY, 3600)
    assert url.startswith(f'https://{DOMAIN}/{KEY}?') and 'Key-Pair-Id=KTEST' in url
    _verify(public_key, url)


def test_the_secret_is_read_once_not_per_url(secret):
    store = make_store(_settings())

    store.signed_url(KEY, 60)
    store.signed_url(KEY, 60)

    assert secret.call_count == 1


@pytest.mark.parametrize('setting, variable', [
    ('export_bucket', 'BIOINDEX_EXPORT_BUCKET'),
    ('export_cf_domain', 'BIOINDEX_EXPORT_CF_DOMAIN'),
    ('export_cf_key_id', 'BIOINDEX_EXPORT_CF_KEY_ID'),
    ('export_cf_private_key_secret', 'BIOINDEX_EXPORT_CF_PRIVATE_KEY_SECRET'),
])
def test_make_store_cloudfront_needs_each_setting(secret, setting, variable):
    with pytest.raises(ValueError, match=variable) as raised:
        make_store(_settings(**{setting: None}))

    assert "'cloudfront'" in str(raised.value)
    # nothing is read from the secret store while the settings cannot work
    secret.assert_not_called()


def test_make_store_cloudfront_names_every_missing_setting(secret):
    with pytest.raises(ValueError) as raised:
        make_store(_settings(export_bucket=None, export_cf_domain='', export_cf_key_id=None,
                             export_cf_private_key_secret=None))

    message = str(raised.value)
    for variable in ('BIOINDEX_EXPORT_BUCKET', 'BIOINDEX_EXPORT_CF_DOMAIN', 'BIOINDEX_EXPORT_CF_KEY_ID',
                     'BIOINDEX_EXPORT_CF_PRIVATE_KEY_SECRET'):
        assert variable in message


@pytest.mark.parametrize('domain', [
    f'https://{DOMAIN}',
    f'http://{DOMAIN}',
    f'{DOMAIN}/',
    f'{DOMAIN}/exports',
    f' {DOMAIN}',
    f'{DOMAIN}\n',
    f'{DOMAIN}\t',
    'dxyz cloudfront.net',
])
def test_make_store_cloudfront_refuses_a_domain_that_is_not_a_bare_host(secret, domain):
    # the url is built as https://<domain>/<key>, so any of these makes every link wrong
    with pytest.raises(ValueError, match='^BIOINDEX_EXPORT_CF_DOMAIN must be a bare host name') as raised:
        make_store(_settings(export_cf_domain=domain))

    assert repr(domain) in str(raised.value)
    secret.assert_not_called()


@pytest.mark.parametrize('domain', [DOMAIN, 'downloads.example.org', 'downloads.example.org:8443'])
def test_make_store_cloudfront_takes_a_bare_host(secret, domain):
    store = make_store(_settings(export_cf_domain=domain))

    assert store.signed_url(KEY, 60)[0].startswith(f'https://{domain}/{KEY}?')


def test_without_signing_the_domain_is_not_checked(secret):
    # the job never builds a url, as it never reads the other distribution settings
    assert type(make_store(_settings(export_cf_domain=f'https://{DOMAIN}/'), signing=False)) is S3ExportStore


@pytest.mark.parametrize('contents', [{}, {'other': 'x'}, {'private_key': ''}, {'private_key': None}, 'a-string'])
def test_a_secret_without_a_private_key_raises(monkeypatch, contents):
    monkeypatch.setattr(export_store.aws, 'secret_lookup', MagicMock(return_value=contents))

    with pytest.raises(ValueError, match='private_key') as raised:
        make_store(_settings())

    assert SECRET_ID in str(raised.value)


def test_a_secret_holding_an_invalid_key_raises_at_startup(monkeypatch):
    monkeypatch.setattr(export_store.aws, 'secret_lookup', MagicMock(return_value={'private_key': 'oops'}))
    monkeypatch.setattr(export_store.boto3, 'client', lambda *a, **k: MagicMock())

    with pytest.raises(ValueError, match='private key'):
        make_store(_settings())


def test_a_failure_to_read_the_secret_propagates(monkeypatch):
    monkeypatch.setattr(export_store.aws, 'secret_lookup', MagicMock(side_effect=RuntimeError('no access')))

    with pytest.raises(RuntimeError, match='no access'):
        make_store(_settings())


# --- the job never signs ---------------------------------------------------------

def test_without_signing_cloudfront_is_a_plain_s3_store_and_reads_no_secret(secret):
    store = make_store(_settings(), signing=False)

    assert type(store) is S3ExportStore
    assert store.uri('k') == 's3://the-bucket/k'
    secret.assert_not_called()


def test_without_signing_the_distribution_settings_are_not_needed(secret):
    store = make_store(
        _settings(export_cf_domain=None, export_cf_key_id=None, export_cf_private_key_secret=None),
        signing=False)

    assert type(store) is S3ExportStore
    secret.assert_not_called()


def test_without_signing_cloudfront_still_needs_a_bucket(secret):
    with pytest.raises(ValueError, match='BIOINDEX_EXPORT_BUCKET'):
        make_store(_settings(export_bucket=None), signing=False)

    secret.assert_not_called()


def test_signing_defaults_to_on(secret):
    assert isinstance(make_store(_settings()), CloudFrontExportStore)


def test_the_other_kinds_ignore_signing(secret, tmp_path):
    local = make_store(_settings(export_store='local', export_local_dir=str(tmp_path)), signing=False)
    s3 = make_store(_settings(export_store='s3'), signing=False)

    assert type(local) is LocalExportStore
    assert type(s3) is S3ExportStore
    secret.assert_not_called()
