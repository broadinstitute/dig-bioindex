"""
Where bulk exports are kept. The export service claims an export by creating
its spec exactly once, and the export job streams the data file in; the stores
here make those two things safe on a local directory and on S3, and on S3
behind a CloudFront distribution that hands out the download links.

Keys are full object keys that already carry the export prefix (see
exports.ExportKeys), so a store never needs to know the layout.
"""
import contextlib
import datetime
import io
import os
import pathlib
import tempfile
import urllib.parse
from typing import BinaryIO, Callable, Protocol, runtime_checkable

import boto3
import botocore.config
import botocore.exceptions
import botocore.signers
import orjson
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from . import aws

# An absent object is NoSuchKey to a GET, but a HEAD response has no body to
# parse a code from, so botocore reports the bare status ('404') instead.
# NoSuchBucket is deliberately not here: a wrong bucket is a deployment fault,
# not a missing file.
_MISSING_CODES = {'NoSuchKey', '404', 'NotFound'}

# Both mean another writer owns the key: 412 is the key already existing, 409 is
# S3 refusing because a concurrent conditional write to it is still in flight.
_LOST_RACE_CODES = {'PreconditionFailed', 'ConditionalRequestConflict'}

_STORE_KINDS = ('local', 's3', 'cloudfront')


@runtime_checkable
class ExportStore(Protocol):
    def exists(self, key: str) -> bool: ...

    def read_json(self, key: str) -> dict | None: ...

    def write_json(self, key: str, obj) -> None: ...

    def create_json_exclusive(self, key: str, obj) -> bool: ...

    def delete(self, key: str) -> None: ...

    def open_writer(self, key: str) -> BinaryIO: ...

    def size(self, key: str) -> int: ...

    def signed_url(self, key: str, ttl: int) -> tuple[str, datetime.datetime]: ...

    def uri(self, key: str) -> str: ...

    def key_from_uri(self, uri: str) -> str: ...


class _PublishingWriter(io.RawIOBase):
    """
    A write-only file that reaches the store only if it is closed cleanly.

    Bytes go to a temporary file; `publish` moves the finished file into place
    on close(). Leaving a `with` block by an exception, or dropping the writer
    unclosed, discards the file instead, so a half-written export is never
    visible and never mistaken for a finished one.
    """
    _file = None

    def __init__(self, directory: str | None, publish: Callable[[str], None]):
        super().__init__()
        self._publish = publish
        self._file = tempfile.NamedTemporaryFile(
            'wb', dir=directory, prefix='.export-', suffix='.part', delete=False)

    def writable(self):
        return True

    def write(self, data):
        return self._file.write(data)

    def flush(self):
        super().flush()  # raises once closed
        if self._file is not None and not self._file.closed:
            self._file.flush()

    def close(self):
        if self.closed:
            return
        try:
            self._file.close()
            self._publish(self._file.name)
        finally:
            self._release()

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.close()
        else:
            self._release()

    def __del__(self):
        # IOBase would close() an abandoned writer, which here means publish
        # whatever was written so far
        self._release()

    def _release(self):
        """Drop the temporary file, if it is still there, and mark closed."""
        if self.closed:
            return
        if self._file is not None:
            with contextlib.suppress(OSError):
                self._file.close()
            with contextlib.suppress(OSError):
                os.unlink(self._file.name)
        super().close()


class LocalExportStore:
    """
    Exports in a directory tree, for development and tests.
    """

    def __init__(self, root: str):
        self._root = pathlib.Path(os.path.abspath(root))

    def _path(self, key: str) -> pathlib.Path:
        # keys come from internal ids, but a key that could leave the root is
        # refused here rather than trusted to be well formed
        pure = pathlib.PurePosixPath(key)
        if not pure.parts or pure.is_absolute() or '..' in pure.parts:
            raise ValueError(f"unsafe export key {key!r}")
        return self._root.joinpath(*pure.parts)

    def exists(self, key):
        return self._path(key).is_file()

    def read_json(self, key):
        try:
            return orjson.loads(self._path(key).read_bytes())
        except FileNotFoundError:
            return None

    def write_json(self, key, obj):
        # replaced whole, so a reader sees the old document or the new, never half
        with self.open_writer(key) as f:
            f.write(orjson.dumps(obj))

    def create_json_exclusive(self, key, obj):
        path = self._path(key)
        data = orjson.dumps(obj)
        # os.link publishes the finished file and refuses an existing name, so
        # the claim is exclusive and no reader ever sees half of it
        writer = self._writer(path, os.link)
        try:
            with writer as f:
                f.write(data)
        except FileExistsError:
            return False
        return True

    def delete(self, key):
        self._path(key).unlink(missing_ok=True)

    def open_writer(self, key):
        return self._writer(self._path(key), os.replace)

    @staticmethod
    def _writer(path, place):
        path.parent.mkdir(parents=True, exist_ok=True)
        # the temp file lives beside its destination so placing it never
        # crosses a filesystem and stays atomic
        return _PublishingWriter(str(path.parent), lambda tmp: place(tmp, path))

    def size(self, key):
        return self._path(key).stat().st_size

    def signed_url(self, key, ttl):
        expires_at = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=ttl)
        return self._path(key).as_uri(), expires_at

    def uri(self, key):
        return str(self._path(key))

    def key_from_uri(self, uri):
        try:
            relative = pathlib.Path(os.path.abspath(uri)).relative_to(self._root)
        except ValueError:
            raise ValueError(f"{uri!r} is not inside the export directory") from None
        if not relative.parts:
            raise ValueError(f"{uri!r} is the export directory, not an export object")
        return relative.as_posix()


class S3ExportStore:
    """
    Exports in an S3 bucket.
    """

    def __init__(self, bucket: str, client=None):
        self._bucket = bucket
        # SigV4 is pinned because a default client signs presigned urls with the
        # legacy scheme, which S3 refuses for SSE-KMS objects and newer regions
        self._client = client if client is not None else boto3.client(
            's3', config=botocore.config.Config(signature_version='s3v4'))

    def exists(self, key):
        try:
            self._client.head_object(Bucket=self._bucket, Key=key)
        except botocore.exceptions.ClientError as e:
            if _error_code(e) in _MISSING_CODES:
                return False
            raise
        return True

    def read_json(self, key):
        try:
            response = self._client.get_object(Bucket=self._bucket, Key=key)
        except botocore.exceptions.ClientError as e:
            if _error_code(e) in _MISSING_CODES:
                return None
            raise
        return orjson.loads(response['Body'].read())

    def write_json(self, key, obj):
        self._client.put_object(
            Bucket=self._bucket, Key=key, Body=orjson.dumps(obj), ContentType='application/json')

    def create_json_exclusive(self, key, obj):
        try:
            self._client.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=orjson.dumps(obj),
                ContentType='application/json',
                IfNoneMatch='*',
            )
        except botocore.exceptions.ClientError as e:
            if _error_code(e) in _LOST_RACE_CODES or _status(e) == 412:
                return False
            raise
        return True

    def delete(self, key):
        # S3 reports success for a key that is not there
        self._client.delete_object(Bucket=self._bucket, Key=key)

    def open_writer(self, key):
        # gzip as the type but not as an encoding: ContentEncoding would have a
        # browser decompress the download into the jsonl instead of the .gz
        extra = {'ContentType': 'application/gzip'} if key.endswith('.gz') else None
        return _PublishingWriter(None, lambda tmp: self._client.upload_file(
            Filename=tmp, Bucket=self._bucket, Key=key, ExtraArgs=extra))

    def size(self, key):
        try:
            return self._client.head_object(Bucket=self._bucket, Key=key)['ContentLength']
        except botocore.exceptions.ClientError as e:
            if _error_code(e) in _MISSING_CODES:
                raise FileNotFoundError(key) from None
            raise

    def signed_url(self, key, ttl):
        # taken before signing, so the reported expiry is never later than the real one
        expires_at = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=ttl)
        url = self._client.generate_presigned_url(
            'get_object', Params={'Bucket': self._bucket, 'Key': key}, ExpiresIn=ttl)
        return url, expires_at

    def uri(self, key):
        return f's3://{self._bucket}/{key}'

    def key_from_uri(self, uri):
        prefix = f's3://{self._bucket}/'
        if not uri.startswith(prefix) or len(uri) == len(prefix):
            raise ValueError(f"{uri!r} is not an object in s3://{self._bucket}")
        return uri[len(prefix):]


class CloudFrontExportStore(S3ExportStore):
    """
    Exports in an S3 bucket that a CloudFront distribution serves. Objects are
    read and written through S3 exactly as before, so the export job and
    `uri` are unchanged; only the download link differs, because it is a
    CloudFront signed url (a canned policy) and not an S3 presigned one.

    The key is parsed here, once, so one that cannot sign stops the process at
    startup rather than failing the first download.
    """

    def __init__(self, bucket: str, domain: str, key_id: str, private_key_pem: bytes | str, client=None,
                 clock: Callable[[], datetime.datetime] | None = None):
        super().__init__(bucket, client)
        self._domain = domain
        self._clock = clock or (lambda: datetime.datetime.now(datetime.timezone.utc))
        self._signer = botocore.signers.CloudFrontSigner(key_id, _rsa_signer(private_key_pem))

    def signed_url(self, key, ttl):
        # whole seconds, because that is all the url can say: the expiry
        # reported to the caller is then the one CloudFront enforces, and is
        # never later than the ttl allows
        expires_at = (self._clock() + datetime.timedelta(seconds=ttl)).replace(microsecond=0)
        url = f"https://{self._domain}/{urllib.parse.quote(key, safe='/')}"
        return self._signer.generate_presigned_url(url, date_less_than=expires_at), expires_at


def _rsa_signer(private_key_pem: bytes | str) -> Callable[[bytes], bytes]:
    """
    A function that signs a message with the key, in the form CloudFrontSigner
    wants, or a ValueError if the key cannot sign.
    """
    pem = private_key_pem.encode() if isinstance(private_key_pem, str) else private_key_pem
    try:
        key = serialization.load_pem_private_key(pem, password=None)
    except (ValueError, TypeError, UnsupportedAlgorithm) as e:
        # TypeError is a passphrase-protected key, which has nobody to ask
        raise ValueError(f"the CloudFront private key is not a usable PEM private key: {e}") from None
    if not isinstance(key, rsa.RSAPrivateKey):
        raise ValueError("the CloudFront private key must be an RSA key")

    def sign(message: bytes) -> bytes:
        # SHA-1 is what CloudFront verifies a signed url with; a stronger hash
        # makes every url invalid, so do not upgrade it
        return key.sign(message, padding.PKCS1v15(), hashes.SHA1())

    return sign


def _error_code(error: botocore.exceptions.ClientError):
    return error.response.get('Error', {}).get('Code')


def _status(error: botocore.exceptions.ClientError):
    return error.response.get('ResponseMetadata', {}).get('HTTPStatusCode')


def make_store(settings, *, signing: bool = True) -> ExportStore | None:
    """
    The store the settings ask for, or None when exports have no store. A
    setting that cannot work is an error here, at startup, rather than on the
    first export.

    `signing` is whether the caller hands out download links. Only the web
    service does; the export job just moves objects, so it asks for no signing
    and a CloudFront store then comes back as a plain S3 one, which never reads
    the private key and so never needs to be allowed to. The other kinds ignore
    it.
    """
    kind = settings.export_store
    if not kind:
        return None

    if kind == 'local':
        if not settings.export_local_dir:
            raise ValueError("export store 'local' needs BIOINDEX_EXPORT_LOCAL_DIR")
        return LocalExportStore(settings.export_local_dir)

    if kind == 's3':
        if not settings.export_bucket:
            raise ValueError("export store 's3' needs BIOINDEX_EXPORT_BUCKET")
        return S3ExportStore(settings.export_bucket)

    if kind == 'cloudfront':
        return _make_cloudfront_store(settings, signing)

    raise ValueError(
        f"unknown export store {kind!r}; BIOINDEX_EXPORT_STORE must be one of {', '.join(_STORE_KINDS)}")


def _make_cloudfront_store(settings, signing: bool) -> S3ExportStore:
    required = [('BIOINDEX_EXPORT_BUCKET', settings.export_bucket)]
    if signing:
        required += [
            ('BIOINDEX_EXPORT_CF_DOMAIN', settings.export_cf_domain),
            ('BIOINDEX_EXPORT_CF_KEY_ID', settings.export_cf_key_id),
            ('BIOINDEX_EXPORT_CF_PRIVATE_KEY_SECRET', settings.export_cf_private_key_secret),
        ]
    missing = [name for name, value in required if not value]
    if missing:
        raise ValueError(f"export store 'cloudfront' needs {', '.join(missing)}")

    if not signing:
        return S3ExportStore(settings.export_bucket)

    # every link is built as https://<domain>/<key>, so a scheme, a path or
    # stray whitespace (a newline pasted in with it) would make each one wrong
    domain = settings.export_cf_domain
    if '/' in domain or any(c.isspace() for c in domain):
        raise ValueError(f'BIOINDEX_EXPORT_CF_DOMAIN must be a bare host name, without a scheme, '
                         f'path or whitespace; got {domain!r}')

    secret_id = settings.export_cf_private_key_secret
    secret = aws.secret_lookup(secret_id)
    pem = secret.get('private_key') if isinstance(secret, dict) else None
    if not pem:
        raise ValueError(f"secret {secret_id!r} has no 'private_key' for the CloudFront export store")

    return CloudFrontExportStore(
        settings.export_bucket, settings.export_cf_domain, settings.export_cf_key_id, pem)
