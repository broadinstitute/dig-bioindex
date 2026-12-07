"""
Where bulk exports are kept. The export service claims an export by creating
its spec exactly once, and the export job streams the data file in; the stores
here make those two things safe on a local directory and on S3.

Keys are full object keys that already carry the export prefix (see
exports.ExportKeys), so a store never needs to know the layout.
"""
import contextlib
import datetime
import io
import os
import pathlib
import tempfile
from typing import BinaryIO, Callable, Protocol, runtime_checkable

import boto3
import botocore.config
import botocore.exceptions
import orjson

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


def _error_code(error: botocore.exceptions.ClientError):
    return error.response.get('Error', {}).get('Code')


def _status(error: botocore.exceptions.ClientError):
    return error.response.get('ResponseMetadata', {}).get('HTTPStatusCode')


def make_store(settings) -> ExportStore | None:
    """
    The store the settings ask for, or None when exports have no store. A
    setting that cannot work is an error here, at startup, rather than on the
    first export.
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
        raise ValueError("export store 'cloudfront' is not available yet")

    raise ValueError(
        f"unknown export store {kind!r}; BIOINDEX_EXPORT_STORE must be one of {', '.join(_STORE_KINDS)}")
