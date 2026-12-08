"""
A RecordReader over in-memory records, for tests that shape what a reader yields.

Each inner list of `sources` becomes one bounded RecordSource, with its own
JSON-lines body behind its own key, so the offsets and lengths the reader
computes slice the right body and byte counts can be worked out from r_lines.
"""
import itertools
import types

import orjson

import bioindex.lib.reader as reader_module
from bioindex.lib.reader import RecordReader, RecordSource

# Bodies live at module level, under keys no two readers share, so a test can
# build more than one reader without the second patch hiding the first's data.
_BODIES: dict[str, bytes] = {}
_COUNTER = itertools.count()


def r_lines(sources: list[list[dict]]) -> list[list[bytes]]:
    """
    The encoded lines of each source, newline included: exactly what the reader
    counts into bytes_read.
    """
    return [[orjson.dumps(record) + b"\n" for record in source] for source in sources]


def _fake_read_lined_object(bucket, key, offset=0, length=None):
    body = _BODIES[key][offset:offset + length if length else None]
    return iter(line.decode() for line in body.splitlines())


def make_reader(monkeypatch, sources: list[list[dict]], **reader_args) -> RecordReader:
    """
    A RecordReader with one bounded source per inner list of records.
    `reader_args` (record_filter, restricted, ...) go to the RecordReader as is.
    """
    monkeypatch.setattr("bioindex.lib.reader.read_lined_object", _fake_read_lined_object)

    reader_id = next(_COUNTER)
    record_sources = []

    for i, lines in enumerate(r_lines(sources)):
        key = f"fake-reader-{reader_id}-{i}.json"
        _BODIES[key] = b"".join(lines)
        record_sources.append(RecordSource(key=key, start=0, end=len(_BODIES[key]), bounded=True))

    config = types.SimpleNamespace(s3_bucket="test-bucket")
    index = types.SimpleNamespace(compressed=False)

    return RecordReader(config, record_sources, index, **reader_args)


def fail_source(monkeypatch, reader: RecordReader, source_index: int, failure) -> str:
    """
    Make reading one of the reader's sources fail, and leave the others as they
    are. `failure` is given the source's lines and returns what the read hands
    back, so it can raise at once, return None as a missing object does, or
    return an iterator that raises partway. Returns the failing source's key.
    """
    bad = reader.sources[source_index].key
    healthy = reader_module.read_lined_object

    def read(bucket, key, offset=0, length=None):
        lines = healthy(bucket, key, offset=offset, length=length)
        return failure(lines) if key == bad else lines

    monkeypatch.setattr("bioindex.lib.reader.read_lined_object", read)
    return bad
