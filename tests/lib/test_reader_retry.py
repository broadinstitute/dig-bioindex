import subprocess
import types

import pytest

from bioindex.lib import reader as reader_mod
from bioindex.lib.reader import RecordReader, RecordSource

CONTENT = b"".join(b'{"i":%d}\n' % i for i in range(6))
RECORD_BYTES = 8
ALL_RECORDS = [{"i": i} for i in range(6)]


@pytest.fixture
def bgzf_path(tmp_path):
    raw = tmp_path / "data.json"
    raw.write_bytes(CONTENT)
    subprocess.run(["bgzip", "-k", str(raw)], check=True)
    gz = tmp_path / "data.json.gz"
    subprocess.run(["bgzip", "-r", str(gz)], check=True)
    return gz


@pytest.fixture
def no_backoff(monkeypatch):
    monkeypatch.setattr(reader_mod.time, "sleep", lambda _: None)


@pytest.fixture
def bgzip(monkeypatch, bgzf_path):
    """
    Run the real bgzip against a local bgzf file, but let a test say which
    attempts should fail. A failing attempt still streams `truncate_after`
    records before dying, which is what a dropped S3 connection looks like.
    """
    real_popen = subprocess.Popen
    calls = []

    def install(fail_attempts=(), truncate_after=0):
        def wrapper(cmd, *args, **kwargs):
            cmd = [str(bgzf_path) if str(a).startswith("s3://") else a for a in cmd]
            calls.append(cmd)

            if len(calls) - 1 in fail_attempts:
                # emit some records, then exit non-zero
                script = (f"{_quote(cmd)} | head -c {truncate_after * RECORD_BYTES}; "
                          f"echo 'read failed: SlowDown' >&2; exit 1")
                return real_popen(["sh", "-c", script], *args, **kwargs)

            return real_popen(cmd, *args, **kwargs)

        monkeypatch.setattr("bioindex.lib.reader.subprocess.Popen", wrapper)
        return calls

    return install


def _quote(cmd):
    return " ".join(f"'{c}'" for c in cmd)


def _reader():
    config = types.SimpleNamespace(s3_bucket="test-bucket")
    index = types.SimpleNamespace(compressed=True)
    source = RecordSource(key="data.json.gz", start=0, end=len(CONTENT), bounded=True)
    return RecordReader(config, [source], index)


def test_a_clean_read_runs_bgzip_once(bgzip):
    calls = bgzip()
    assert list(_reader().records) == ALL_RECORDS
    assert len(calls) == 1


def test_an_early_stop_is_not_retried_and_cleans_up_bgzip(bgzip, monkeypatch):
    calls = bgzip()
    procs = []
    launch = reader_mod.subprocess.Popen
    monkeypatch.setattr("bioindex.lib.reader.subprocess.Popen",
                        lambda cmd, *a, **kw: (procs.append(launch(cmd, *a, **kw)), procs[-1])[1])

    r = _reader()
    r.set_stop_condition(lambda: r.count >= 2)

    assert list(r.records) == ALL_RECORDS[:2]
    assert len(calls) == 1
    assert not r.at_end

    # the subprocess was closed and reaped, as when a read is abandoned
    assert procs[0].stdout.closed
    assert procs[0].returncode is not None


def test_an_early_stop_is_not_mistaken_for_a_failed_read(bgzip, no_backoff):
    # bgzip would go on to die non-zero after four records; stopping at two
    # means that is never looked at, so there is nothing to retry
    calls = bgzip(fail_attempts=(0,), truncate_after=4)

    r = _reader()
    r.set_stop_condition(lambda: r.count >= 2)

    assert list(r.records) == ALL_RECORDS[:2]
    assert len(calls) == 1


def test_bgzip_is_launched_with_the_resolved_credentials(bgzip, monkeypatch):
    frozen = types.SimpleNamespace(access_key="AKIA", secret_key="shh", token="tok")
    monkeypatch.setattr(reader_mod._session, "get_credentials",
                        lambda: types.SimpleNamespace(get_frozen_credentials=lambda: frozen))
    bgzip()

    launched = []
    real = reader_mod.subprocess.Popen
    monkeypatch.setattr("bioindex.lib.reader.subprocess.Popen",
                        lambda cmd, *a, **kw: (launched.append(kw), real(cmd, *a, **kw))[1])

    list(_reader().records)

    # htslib reads credentials from the environment and nowhere else
    assert launched[0]["env"]["AWS_ACCESS_KEY_ID"] == "AKIA"
    assert launched[0]["env"]["AWS_SESSION_TOKEN"] == "tok"


def test_a_failed_read_resumes_without_repeating_records(bgzip, no_backoff):
    # the first attempt dies after handing back two records
    calls = bgzip(fail_attempts=(0,), truncate_after=2)

    assert list(_reader().records) == ALL_RECORDS

    # the retry seeks past what the first attempt already yielded
    assert len(calls) == 2
    assert calls[0][1:3] == ["-b", "0"]
    assert calls[1][1:3] == ["-b", str(2 * RECORD_BYTES)]


def test_it_gives_up_after_the_configured_number_of_retries(bgzip, no_backoff, monkeypatch):
    monkeypatch.setattr(reader_mod, "BGZIP_MAX_RETRIES", 2)
    calls = bgzip(fail_attempts=(0, 1, 2), truncate_after=0)

    with pytest.raises(subprocess.CalledProcessError):
        list(_reader().records)

    assert len(calls) == 3  # the first try plus two retries


def test_bgzip_stderr_is_logged_when_a_read_fails(bgzip, no_backoff, caplog):
    bgzip(fail_attempts=(0,), truncate_after=1)

    with caplog.at_level("WARNING"):
        list(_reader().records)

    assert "SlowDown" in caplog.text


def test_credentials_are_handed_to_the_subprocess(monkeypatch):
    frozen = types.SimpleNamespace(access_key="AKIA", secret_key="shh", token="tok")
    monkeypatch.setattr(reader_mod._session, "get_credentials",
                        lambda: types.SimpleNamespace(get_frozen_credentials=lambda: frozen))

    env = reader_mod._bgzip_env()
    assert env["AWS_ACCESS_KEY_ID"] == "AKIA"
    assert env["AWS_SECRET_ACCESS_KEY"] == "shh"
    assert env["AWS_SESSION_TOKEN"] == "tok"


def test_an_inherited_session_token_is_dropped_with_token_free_credentials(monkeypatch):
    # keys resolved from a profile next to a token inherited from some earlier
    # assume-role is a credential set that cannot sign
    monkeypatch.setenv("AWS_SESSION_TOKEN", "stale-from-an-expired-assume-role")
    frozen = types.SimpleNamespace(access_key="AKIA", secret_key="shh", token=None)
    monkeypatch.setattr(reader_mod._session, "get_credentials",
                        lambda: types.SimpleNamespace(get_frozen_credentials=lambda: frozen))

    assert "AWS_SESSION_TOKEN" not in reader_mod._bgzip_env()


def test_an_inherited_session_token_is_replaced_not_merged(monkeypatch):
    monkeypatch.setenv("AWS_SESSION_TOKEN", "stale-from-an-expired-assume-role")
    frozen = types.SimpleNamespace(access_key="AKIA", secret_key="shh", token="fresh")
    monkeypatch.setattr(reader_mod._session, "get_credentials",
                        lambda: types.SimpleNamespace(get_frozen_credentials=lambda: frozen))

    assert reader_mod._bgzip_env()["AWS_SESSION_TOKEN"] == "fresh"


def test_the_environment_is_left_alone_when_boto3_resolves_nothing(monkeypatch):
    # nothing to be consistent with, so do not strip what the caller set up
    monkeypatch.setenv("AWS_SESSION_TOKEN", "inherited")
    monkeypatch.setattr(reader_mod._session, "get_credentials", lambda: None)

    assert reader_mod._bgzip_env()["AWS_SESSION_TOKEN"] == "inherited"


def test_the_ambient_environment_survives_when_boto3_has_no_credentials(monkeypatch):
    monkeypatch.setattr(reader_mod._session, "get_credentials", lambda: None)
    monkeypatch.setenv("SOME_UNRELATED_VAR", "kept")

    env = reader_mod._bgzip_env()
    assert env["SOME_UNRELATED_VAR"] == "kept"
