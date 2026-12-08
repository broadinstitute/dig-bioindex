"""
A runner starts an export's job and reports how that job is doing. The job is
always the CLI command `bioindex export --spec <uri>`; the runners differ only
in where it runs, which is a child process of the web server in development and
an AWS Batch job in production.

Every state a runner reports is one of four answers, whatever is behind it:
`pending` (still to finish), `succeeded`, `failed` (with a reason), or
`unknown` (the runner has no record of the job). The export service treats
`unknown` as lost.
"""
import subprocess
import sys
import threading

import boto3

_RUNNER_KINDS = ('local', 'batch')

# Batch's states for a job that has not finished. A job moves through them in
# this order, so none needs telling apart here.
_BATCH_PENDING = frozenset(('SUBMITTED', 'PENDING', 'RUNNABLE', 'STARTING', 'RUNNING'))


class ExportRunner:
    """
    What the export service needs of a runner.
    """

    def submit(self, spec_uri: str, export_id: str) -> str:
        """
        Start the job for the export whose spec is at `spec_uri`, and return a
        ref that `status` accepts.
        """
        raise NotImplementedError

    def status(self, job_ref: str) -> tuple[str, str | None]:
        """
        The job's state, and for a failure the reason.
        """
        raise NotImplementedError

    def queued_count(self, stop_at: int) -> int:
        """
        How many jobs are waiting to start, counted only until it exceeds
        `stop_at`, so a deep queue is not walked just to say it is too deep.
        """
        raise NotImplementedError


class LocalRunner(ExportRunner):
    """
    Runs each job as a child of this process. The table of children lives in
    this process, so another process, or this one after a restart, cannot see
    them and answers `unknown`; that makes this runner for development and
    single-process use only.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._processes: dict[str, subprocess.Popen] = {}

    def submit(self, spec_uri, export_id):
        # stdout and stderr are the server's own, so the job's log lands in the
        # server's output. sys.executable is read here, per call, to run the
        # same interpreter (and so the same environment) as the server.
        process = subprocess.Popen([sys.executable, '-m', 'bioindex.main', 'export', '--spec', spec_uri])
        ref = f'local-{process.pid}'
        with self._lock:
            self._processes[ref] = process
        return ref

    def status(self, job_ref):
        with self._lock:
            process = self._processes.get(job_ref)
            if process is None:
                return 'unknown', None

            # polling is what reaps a finished child, so it is not left a zombie
            code = process.poll()

        if code is None:
            return 'pending', None
        if code == 0:
            return 'succeeded', None
        return 'failed', f'exit {code}'

    def queued_count(self, stop_at):
        # a child starts at once; nothing ever waits
        return 0


class BatchRunner(ExportRunner):
    """
    Runs each job on AWS Batch. Errors from Batch propagate, since what to do
    about an unreachable Batch is the export service's decision.
    """

    def __init__(self, queue: str, job_definition: str, client=None):
        self._queue = queue
        self._job_definition = job_definition
        self._client = client if client is not None else boto3.client('batch')

    def submit(self, spec_uri, export_id):
        response = self._client.submit_job(
            jobName=f'bioindex-export-{export_id}',
            jobQueue=self._queue,
            jobDefinition=self._job_definition,
            parameters={'spec': spec_uri},
        )
        return response['jobId']

    def status(self, job_ref):
        jobs = self._client.describe_jobs(jobs=[job_ref])['jobs']
        if not jobs:
            return 'unknown', None

        batch_state = jobs[0]['status']
        if batch_state in _BATCH_PENDING:
            return 'pending', None
        if batch_state == 'SUCCEEDED':
            return 'succeeded', None
        if batch_state == 'FAILED':
            return 'failed', jobs[0].get('statusReason') or 'job failed'

        # not waited on: a state Batch adds later would otherwise read as
        # "still running" for ever
        return 'unknown', f'unexpected Batch status {batch_state}'

    def queued_count(self, stop_at):
        # RUNNABLE is the state of a job that is ready and waiting for capacity
        # to run on, which is what a backed-up queue is made of
        count = 0
        params = {'jobQueue': self._queue, 'jobStatus': 'RUNNABLE'}
        while True:
            page = self._client.list_jobs(**params)
            count += len(page['jobSummaryList'])
            token = page.get('nextToken')
            if count > stop_at or not token:
                return count
            params['nextToken'] = token


def make_runner(settings) -> ExportRunner:
    """
    The runner the settings ask for. A setting that cannot work is an error
    here, at startup, rather than on the first export.
    """
    kind = settings.export_runner or 'local'

    if kind == 'local':
        return LocalRunner()

    if kind == 'batch':
        needs = (
            ('BIOINDEX_EXPORT_JOB_QUEUE', settings.export_job_queue),
            ('BIOINDEX_EXPORT_JOB_DEFINITION', settings.export_job_definition),
        )
        missing = [name for name, value in needs if not value]
        if missing:
            raise ValueError(f"export runner 'batch' needs {' and '.join(missing)}")
        return BatchRunner(settings.export_job_queue, settings.export_job_definition)

    raise ValueError(
        f"unknown export runner {kind!r}; BIOINDEX_EXPORT_RUNNER must be one of {', '.join(_RUNNER_KINDS)}")
