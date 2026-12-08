"""
A runner is how an export job gets started and how its fate is learned, and the
export service acts on exactly what these report: a job that is "pending" is
waited on, "failed" releases the budget, and "unknown" is treated as lost and
resubmitted. These pin the mapping from Batch's states and from a child
process's exit code onto those four answers, and that the queue-depth check
reads no more of the queue than it needs to.
"""
import os
import stat
import time
from types import SimpleNamespace

import boto3
import botocore.exceptions
import pytest
from botocore.stub import Stubber

from bioindex.lib import export_runner
from bioindex.lib.export_runner import BatchRunner, LocalRunner, make_runner

QUEUE = 'the-export-queue'
DEFINITION = 'the-export-definition'
SPEC_URI = 's3://the-bucket/exports/portal/abc123/spec.json'
JOB_ID = '11111111-2222-3333-4444-555555555555'


@pytest.fixture
def batch():
    client = boto3.client(
        'batch',
        region_name='us-east-1',
        aws_access_key_id='testing',
        aws_secret_access_key='testing',
    )
    with Stubber(client) as stubber:
        yield BatchRunner(QUEUE, DEFINITION, client=client), stubber


def _job(status, **extra):
    return {
        'jobName': 'bioindex-export-abc123',
        'jobId': JOB_ID,
        'jobQueue': QUEUE,
        'jobDefinition': DEFINITION,
        'status': status,
        'startedAt': 0,
        **extra,
    }


def _summaries(n, token=None):
    page = {'jobSummaryList': [{'jobId': f'job-{i}', 'jobName': f'name-{i}'} for i in range(n)]}
    if token:
        page['nextToken'] = token
    return page


def _list_params(token=None):
    params = {'jobQueue': QUEUE, 'jobStatus': 'RUNNABLE'}
    if token:
        params['nextToken'] = token
    return params


# --- batch runner ----------------------------------------------------------

def test_batch_submit_params(batch):
    runner, stubber = batch
    stubber.add_response(
        'submit_job',
        {'jobName': 'bioindex-export-abc123', 'jobId': JOB_ID},
        {
            'jobName': 'bioindex-export-abc123',
            'jobQueue': QUEUE,
            'jobDefinition': DEFINITION,
            'parameters': {'spec': SPEC_URI},
        },
    )

    ref = runner.submit(SPEC_URI, 'abc123')

    assert ref == JOB_ID
    stubber.assert_no_pending_responses()


@pytest.mark.parametrize('batch_state, expected', [
    ('SUBMITTED', ('pending', None)),
    ('PENDING', ('pending', None)),
    ('RUNNABLE', ('pending', None)),
    ('STARTING', ('pending', None)),
    ('RUNNING', ('pending', None)),
    ('SUCCEEDED', ('succeeded', None)),
    ('FAILED', ('failed', 'Essential container in task exited')),
])
def test_batch_status_mapping(batch, batch_state, expected):
    runner, stubber = batch
    extra = {'statusReason': 'Essential container in task exited'} if batch_state == 'FAILED' else {}
    stubber.add_response('describe_jobs', {'jobs': [_job(batch_state, **extra)]}, {'jobs': [JOB_ID]})

    assert runner.status(JOB_ID) == expected


def test_batch_status_of_a_job_batch_has_no_record_of_is_unknown(batch):
    runner, stubber = batch
    stubber.add_response('describe_jobs', {'jobs': []}, {'jobs': [JOB_ID]})

    assert runner.status(JOB_ID) == ('unknown', None)


def test_batch_failed_without_a_reason_still_says_why_it_failed(batch):
    runner, stubber = batch
    stubber.add_response('describe_jobs', {'jobs': [_job('FAILED')]}, {'jobs': [JOB_ID]})

    assert runner.status(JOB_ID) == ('failed', 'job failed')


def test_batch_status_it_does_not_recognise_is_unknown_not_pending(batch):
    # a state added to Batch later must not read as "keep waiting" forever
    runner, stubber = batch
    stubber.add_response('describe_jobs', {'jobs': [_job('SUSPENDED')]}, {'jobs': [JOB_ID]})

    assert runner.status(JOB_ID) == ('unknown', 'unexpected Batch status SUSPENDED')


def test_batch_queued_count_stops_early(batch):
    runner, stubber = batch
    # only the first page is stubbed: a fetch of the second would raise, so a
    # pass means the count stopped as soon as it passed stop_at
    stubber.add_response('list_jobs', _summaries(2, token='page-2'), _list_params())

    assert runner.queued_count(1) == 2
    stubber.assert_no_pending_responses()


def test_batch_queued_count_reads_on_while_the_count_only_reaches_stop_at(batch):
    # "exceeds" is strict: exactly stop_at queued is not yet over the limit
    runner, stubber = batch
    stubber.add_response('list_jobs', _summaries(2, token='page-2'), _list_params())
    stubber.add_response('list_jobs', _summaries(1), _list_params('page-2'))

    assert runner.queued_count(2) == 3
    stubber.assert_no_pending_responses()


def test_batch_queued_count_reads_every_page_when_stop_at_is_larger_than_the_total(batch):
    runner, stubber = batch
    stubber.add_response('list_jobs', _summaries(2, token='page-2'), _list_params())
    stubber.add_response('list_jobs', _summaries(3, token='page-3'), _list_params('page-2'))
    stubber.add_response('list_jobs', _summaries(1), _list_params('page-3'))

    assert runner.queued_count(100) == 6
    stubber.assert_no_pending_responses()


def test_batch_queued_count_of_an_empty_queue(batch):
    runner, stubber = batch
    stubber.add_response('list_jobs', _summaries(0), _list_params())

    assert runner.queued_count(0) == 0


def test_batch_runner_defaults_to_a_boto3_batch_client(monkeypatch):
    seen = []
    monkeypatch.setattr(export_runner.boto3, 'client', lambda *a, **k: seen.append((a, k)))

    BatchRunner(QUEUE, DEFINITION)

    assert seen == [(('batch',), {})]


@pytest.mark.parametrize('method, args, operation', [
    ('submit', (SPEC_URI, 'abc123'), 'submit_job'),
    ('status', (JOB_ID,), 'describe_jobs'),
    ('queued_count', (5,), 'list_jobs'),
])
def test_batch_errors_reach_the_caller(batch, method, args, operation):
    # what to do about an unreachable Batch is the export service's call
    runner, stubber = batch
    stubber.add_client_error(operation, 'ServerException', 'Batch is unavailable', 500)

    with pytest.raises(botocore.exceptions.ClientError) as raised:
        getattr(runner, method)(*args)

    assert raised.value.response['Error']['Code'] == 'ServerException'


# --- local runner ----------------------------------------------------------

def _stand_in_python(tmp_path, monkeypatch, body):
    """
    Make `sys.executable` a script with the given shell body, so the "export
    job" the runner launches is one whose exit code the test chooses.
    """
    script = tmp_path / 'fake-python'
    script.write_text(f'#!/bin/sh\n{body}\n')
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IRUSR | stat.S_IRGRP | stat.S_IXGRP)
    monkeypatch.setattr(export_runner.sys, 'executable', str(script))
    return script


def _settle(runner, ref, timeout=30):
    """
    Ask for the job's state until it has left `pending`. The job is a script
    that ends in moments, so this spins on a bounded deadline instead of
    sleeping; it also means the state under test is always what `status`
    itself reaped and reported.
    """
    deadline = time.monotonic() + timeout
    while True:
        state = runner.status(ref)
        if state[0] != 'pending' or time.monotonic() > deadline:
            return state


def test_local_runner_reports_exit_code(tmp_path, monkeypatch):
    _stand_in_python(tmp_path, monkeypatch, 'exit 3')
    runner = LocalRunner()

    ref = runner.submit(SPEC_URI, 'abc123')

    assert _settle(runner, ref) == ('failed', 'exit 3')


def test_local_runner_reports_success(tmp_path, monkeypatch):
    _stand_in_python(tmp_path, monkeypatch, 'exit 0')
    runner = LocalRunner()

    ref = runner.submit(SPEC_URI, 'abc123')

    assert _settle(runner, ref) == ('succeeded', None)


def test_local_runner_reports_a_running_job_as_pending(tmp_path, monkeypatch):
    # the child blocks opening a fifo until the test opens the other end, so it
    # cannot have finished when asked, however fast the machine is
    fifo = tmp_path / 'gate'
    os.mkfifo(fifo)
    _stand_in_python(tmp_path, monkeypatch, f'read line < {fifo}')
    runner = LocalRunner()

    ref = runner.submit(SPEC_URI, 'abc123')
    try:
        assert runner.status(ref) == ('pending', None)

        gate = os.open(fifo, os.O_WRONLY)
        os.write(gate, b'go\n')
        os.close(gate)
        assert _settle(runner, ref) == ('succeeded', None)
    finally:
        # a failed assertion must not leave the child blocked on the fifo
        runner._processes[ref].kill()


def test_local_runner_launches_the_export_command(tmp_path, monkeypatch):
    record = tmp_path / 'argv'
    _stand_in_python(tmp_path, monkeypatch, f'printf "%s\\n" "$@" > {record}')
    runner = LocalRunner()

    ref = runner.submit(SPEC_URI, 'abc123')
    _settle(runner, ref)

    assert record.read_text().split() == ['-m', 'bioindex.main', 'export', '--spec', SPEC_URI]


def test_local_runner_ref_names_the_child_process(tmp_path, monkeypatch):
    _stand_in_python(tmp_path, monkeypatch, 'exit 0')
    runner = LocalRunner()

    ref = runner.submit(SPEC_URI, 'abc123')
    pid = runner._processes[ref].pid
    _settle(runner, ref)

    assert ref == f'local-{pid}'


def test_local_runner_does_not_know_a_ref_it_did_not_start():
    # a restarted server, or a different one, has lost the process table
    assert LocalRunner().status('local-12345') == ('unknown', None)


def test_local_runner_keeps_reporting_a_finished_job(tmp_path, monkeypatch):
    # the export service may ask again; the answer must not turn into "unknown"
    _stand_in_python(tmp_path, monkeypatch, 'exit 3')
    runner = LocalRunner()

    ref = runner.submit(SPEC_URI, 'abc123')
    _settle(runner, ref)

    assert runner.status(ref) == ('failed', 'exit 3')
    assert runner.status(ref) == ('failed', 'exit 3')


def test_local_runner_never_reports_a_queue():
    assert LocalRunner().queued_count(0) == 0
    assert LocalRunner().queued_count(100) == 0


# --- make_runner -----------------------------------------------------------

def _settings(**overrides):
    values = dict(
        export_runner='local',
        export_job_queue=None,
        export_job_definition=None,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_make_runner_local():
    assert isinstance(make_runner(_settings()), LocalRunner)


@pytest.mark.parametrize('unset', [None, ''])
def test_make_runner_treats_an_unset_runner_as_local(unset):
    assert isinstance(make_runner(_settings(export_runner=unset)), LocalRunner)


def test_make_runner_batch_takes_its_queue_and_definition_from_the_settings(monkeypatch):
    client = boto3.client(
        'batch',
        region_name='us-east-1',
        aws_access_key_id='testing',
        aws_secret_access_key='testing',
    )
    monkeypatch.setattr(export_runner.boto3, 'client', lambda *a, **k: client)
    runner = make_runner(_settings(
        export_runner='batch', export_job_queue=QUEUE, export_job_definition=DEFINITION))

    assert isinstance(runner, BatchRunner)
    with Stubber(client) as stubber:
        stubber.add_response('submit_job', {'jobName': 'n', 'jobId': JOB_ID}, {
            'jobName': 'bioindex-export-abc123',
            'jobQueue': QUEUE,
            'jobDefinition': DEFINITION,
            'parameters': {'spec': SPEC_URI},
        })
        assert runner.submit(SPEC_URI, 'abc123') == JOB_ID


@pytest.mark.parametrize('missing, overrides', [
    ('BIOINDEX_EXPORT_JOB_QUEUE', dict(export_job_definition=DEFINITION)),
    ('BIOINDEX_EXPORT_JOB_DEFINITION', dict(export_job_queue=QUEUE)),
    ('BIOINDEX_EXPORT_JOB_QUEUE', dict(export_job_queue='', export_job_definition=DEFINITION)),
])
def test_make_runner_batch_needs_a_queue_and_a_definition(missing, overrides):
    with pytest.raises(ValueError, match=missing):
        make_runner(_settings(export_runner='batch', **overrides))


def test_make_runner_batch_with_neither_names_both():
    with pytest.raises(ValueError) as raised:
        make_runner(_settings(export_runner='batch'))

    assert 'BIOINDEX_EXPORT_JOB_QUEUE' in str(raised.value)
    assert 'BIOINDEX_EXPORT_JOB_DEFINITION' in str(raised.value)


def test_make_runner_unknown_kind_names_the_allowed_ones():
    with pytest.raises(ValueError) as raised:
        make_runner(_settings(export_runner='lambda'))

    message = str(raised.value)
    assert "'lambda'" in message
    for allowed in ('local', 'batch'):
        assert allowed in message
