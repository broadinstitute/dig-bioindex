"""
`bioindex export --spec <uri>` is what every export runner starts. It builds
no process-wide Config, because the job does not belong to one portal until it
has read its spec, and it ends with the job's own exit code, which is how a
runner learns what became of it.
"""
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from bioindex import main
from bioindex.lib import exports


@pytest.fixture
def no_global_config(monkeypatch):
    """A Config built by the group would be a failure: this one raises."""
    refuse = MagicMock(side_effect=AssertionError('the export command built a global Config'))
    monkeypatch.setattr(main.config, 'Config', refuse)
    return refuse


def _export(*args):
    return CliRunner().invoke(main.cli, ['--env-file', '', 'export', *args])


def test_cli_export_skips_global_config(no_global_config, monkeypatch):
    job = MagicMock(return_value=0)
    monkeypatch.setattr(exports, 'run_export_job', job)

    result = _export('--spec', '/store/exports/p/abc/spec.json')

    assert result.exit_code == 0, result.output
    job.assert_called_once_with('/store/exports/p/abc/spec.json')
    no_global_config.assert_not_called()


@pytest.mark.parametrize('code', [1, 2, 3])
def test_cli_export_exits_with_the_jobs_code(no_global_config, monkeypatch, code):
    monkeypatch.setattr(exports, 'run_export_job', MagicMock(return_value=code))

    assert _export('--spec', 's3://bucket/exports/p/abc/spec.json').exit_code == code


def test_cli_export_needs_a_spec(no_global_config, monkeypatch):
    job = MagicMock(return_value=0)
    monkeypatch.setattr(exports, 'run_export_job', job)

    result = _export()

    assert result.exit_code == 2
    assert '--spec' in result.output
    job.assert_not_called()


def test_other_commands_still_build_the_global_config(monkeypatch):
    # only serve and export are exempt: every other command is given a Config
    config = object()
    monkeypatch.setattr(main.config, 'Config', lambda: config)
    seen = []

    @main.click.command(name='probe')
    @main.click.pass_obj
    def probe(cfg):
        seen.append(cfg)

    main.cli.add_command(probe)
    try:
        result = CliRunner().invoke(main.cli, ['--env-file', '', 'probe'])
    finally:
        main.cli.commands.pop('probe')

    assert result.exit_code == 0, result.output
    assert seen == [config]
