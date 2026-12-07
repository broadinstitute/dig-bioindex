import concurrent
import os
import secrets
import sys
import time
from enum import Enum

import click
import dotenv
import graphql.utilities
import logging
import orjson
import pymysql
import rich.console
import rich.logging
import rich.table
import sqlalchemy
import uvicorn

from .lib import config, aws
from .lib import exports
from .lib import index
from .lib import migrate
from .lib import ql
from .lib import query
from .lib.s3 import list_objects
from .log_config import LOGGING_CONFIG

# create the global console
console = rich.console.Console(markup=True, emoji=False)


@click.group()
@click.option('--env-file', '-e', type=str, default='.bioindex')
@click.pass_context
def cli(ctx, env_file):
    if env_file:
        logging.info('Loading %s environment variables...', env_file)
        dotenv.load_dotenv(env_file)

    # load the configuration into the click object; the server and an export
    # job are the exceptions: the server builds a Config per portal it serves,
    # and a job cannot know which portal's it needs until it has read its spec
    ctx.obj = None if ctx.invoked_subcommand in ('serve', 'export') else config.Config()


def _maybe_dev_signing_key(dev):
    """
    Generate a throwaway signing key so local dev needs no setup. Never
    overrides an existing key. Returns a warning to print, or None.
    """
    if not dev or os.environ.get('BIOINDEX_TOKEN_SIGNING_KEY'):
        return None

    os.environ['BIOINDEX_TOKEN_SIGNING_KEY'] = secrets.token_hex(32)
    return ('--dev: generated an ephemeral BIOINDEX_TOKEN_SIGNING_KEY; continuation tokens '
            'will not survive a restart. Never use --dev in production.')


@click.command(name='serve')
@click.option('--port', '-p', type=int, default=5000)
@click.option('--workers', '-w', type=int, default=None)
@click.option('--limit-concurrency', type=int, default=None,
              help='Per-worker cap on in-flight requests; past it uvicorn answers 503.')
@click.option('--dev', is_flag=True,
              help='Local dev: generate an ephemeral signing key if unset. Never in production.')
def cli_serve(port, workers, limit_concurrency, dev):
    # Fail fast: the server signs continuation tokens, so the signing key must
    # be present at startup. Without this check a missing key only surfaces as a
    # 500 on the first paginated request.
    from .lib import signed_tokens

    warn = _maybe_dev_signing_key(dev)
    if warn:
        click.echo(f'WARNING: {warn}', err=True)

    try:
        signed_tokens.signing_key()
    except RuntimeError as e:
        raise SystemExit(
            f'{e}\nThe server requires BIOINDEX_TOKEN_SIGNING_KEY (>=32 bytes; '
            f'hex/base64url). For local dev pass --dev (ephemeral key), or '
            f'export BIOINDEX_TOKEN_SIGNING_KEY=$(openssl rand -hex 32)'
        )

    # the deployment sets these in the container environment; a flag wins
    if workers is None:
        workers = int(os.environ.get('BIOINDEX_WORKERS', '1'))
    if limit_concurrency is None:
        limit_concurrency = int(os.environ.get('BIOINDEX_LIMIT_CONCURRENCY', '0'))

    options = {
        'host': '0.0.0.0',
        'port': port,
        'workers': workers,
        'log_config': LOGGING_CONFIG,
        'access_log': False,   # the portal middleware emits the canonical one
        # let in-flight reads finish when a task is replaced
        'timeout_graceful_shutdown': 30,
    }

    # uvicorn has no "unlimited" value for this, so only pass it when set
    if limit_concurrency > 0:
        options['limit_concurrency'] = limit_concurrency

    uvicorn.run('bioindex.server:app', **options)


@click.command(name='export')
@click.option('--spec', 'spec_uri', required=True,
              help="Where the export's spec file is in the export store; export runners pass it.")
def cli_export(spec_uri):
    """
    Run one export: what every export runner starts. Its exit code is the
    job's own, which is all the runner can tell of how it went.
    """
    sys.exit(exports.run_export_job(spec_uri))


@click.command(name='create')
@click.argument('index_name')
@click.argument('rds_table_name')
@click.argument('s3_prefix')
@click.argument('index_schema')
@click.confirmation_option(prompt='This will create/update an index; continue?')
@click.pass_obj
def cli_create(cfg, index_name, rds_table_name, s3_prefix, index_schema):
    engine = migrate.migrate(cfg)

    # parse the schema to ensure validity; create the index
    try:
        index.Index.create(engine, index_name, rds_table_name, s3_prefix, index_schema)

        # successfully completed
        logging.info('Done; build with `index %s`', index_name)
    except AssertionError as e:
        logging.error('Failed to create index %s: %s', index_name, e)


@click.command(name='swap')
@click.argument('temp_name')
@click.argument('canonical_name')
@click.confirmation_option(prompt='Swap the temp index into the canonical name '
                                  '(this drops the old table); continue?')
@click.pass_obj
def cli_swap(cfg, temp_name, canonical_name):
    """Blue/green cutover: promote a built temp index into CANONICAL_NAME."""
    engine = migrate.migrate(cfg)

    old_table = index.Index.swap_into(engine, temp_name, canonical_name)

    # only once the cutover has committed: until then the old table is what
    # the canonical name still points at
    logging.info('Swapped %s into %s; dropping the old table %s',
                 temp_name, canonical_name, old_table)

    # a table name is an identifier, so it cannot be bound as a parameter;
    # let the dialect quote it rather than assuming it needs no escaping
    quoted = engine.dialect.identifier_preparer.quote(old_table)

    with engine.begin() as conn:
        conn.execute(sqlalchemy.text(f'DROP TABLE IF EXISTS {quoted}'))

    logging.info('Done')


@click.command(name='list')
@click.pass_obj
def cli_list(cfg):
    engine = migrate.migrate(cfg)
    indexes = index.Index.list_indexes(engine, False)

    table = rich.table.Table(title='Indexes')
    table.add_column('Last Built')
    table.add_column('Index')
    table.add_column('S3 Prefix')
    table.add_column('Schema')

    for i in sorted(indexes, key=lambda i: i.name):
        built = f'[green]{i.built}[/]' if i.is_built else '[red]Not built[/]'
        table.add_row(built, i.name, i.s3_prefix, str(i.schema))

    console.print(table)


@click.command(name='index')
@click.argument('index_name')
@click.option('--rebuild', '-r', is_flag=True)
@click.option('--use-lambda', '-l', is_flag=True)
@click.option('--use-batch', '-b', is_flag=True)
@click.option('--workers', '-w', type=int, default=None)
@click.confirmation_option(prompt='This will build the index; continue? ')
@click.pass_obj
def cli_index(cfg, index_name, use_lambda, use_batch, rebuild, workers):
    if use_batch and use_lambda:
        raise ValueError('Cannot use both --use-lambda and --use-batch')

    engine = migrate.migrate(cfg)

    # if --use-lambda specified, then ensure that config options are set
    if use_lambda:
        assert cfg.lambda_function, 'BIOINDEX_LAMBDA_FUNCTION not set; cannot use --use-lambda'

    # discover which indexes will be indexes
    idxs = index.Index.lookup_all(engine, index_name)

    # optional build arguments for build/rebuild function
    build_kwargs = {
        'console': console,
        'use_lambda': use_lambda,
        'use_batch': use_batch,
        'workers': workers or (20 if use_lambda or use_batch else 1),
    }

    # build each index specified
    try:
        for i in idxs:
            logging.info(f'Preparing index {i.name} with arity {i.schema.arity}')
            i.prepare(engine, rebuild=rebuild)
        for i in idxs:
            logging.info(f'{"Rebuilding" if rebuild else "Updating"} index {i.name} with arity {i.schema.arity}')

            # build the index
            i.build(cfg, engine, **build_kwargs)

            # finished building all indexes
            logging.info('Done')
    except AssertionError as e:
        logging.error(f'Failed to build index %s: %s', i.name, e)


class BgzipJobType(str, Enum):
    COMPRESS = 'bgzip-job'
    DECOMPRESS = 'unbgzip-job'
    DELETE_JSON = 'json-delete-job'


@click.command(name='compress')
@click.argument('index_name')
@click.argument('prefix')
@click.pass_obj
def cli_compress(cfg, index_name, prefix):
    check_index_and_launch_job(cfg, index_name, prefix, BgzipJobType.COMPRESS)


@click.command(name='compress-array')
@click.argument('index_name')
@click.argument('prefix')
@click.option('--array-size', '-n', type=click.IntRange(1, aws.BATCH_ARRAY_MAX_SIZE), default=None,
              help='Number of Batch array children; defaults to the number of .json files '
                   f'(max {aws.BATCH_ARRAY_MAX_SIZE}). Each child takes every Nth file. '
                   'Each child must finish its share within the job\'s 2 h attempt timeout '
                   '(about 10-15 files of 12 GB).')
@click.option('--threads', '-t', type=click.IntRange(1, 16), default=4, show_default=True,
              help='bgzip threads per child (the job definition provides 4 vCPU)')
@click.option('--no-wait', is_flag=True, help='Submit and return without waiting for the job')
@click.pass_obj
def cli_compress_array(cfg, index_name, prefix, array_size, threads, no_wait):
    """
    Compress an index's .json files with one Batch array child per file.

    This is the opt-in path for indexes whose files are far too large for `compress`
    (which handles a whole prefix inside one task). Originals are left in place; run
    `remove-uncompressed-files` and `update-compressed-status` afterwards as usual.
    """
    if not is_index_prefix_valid(cfg, index_name, prefix):
        console.print(f'Could not find unique index with name {index_name} and prefix {prefix}')
        sys.exit(1)

    s3_path = cfg.s3_path(prefix)
    n_files = sum(1 for _ in list_objects(cfg.s3_bucket, s3_path, only='*.json'))
    if n_files == 0:
        console.print(f'No .json files under s3://{cfg.s3_bucket}/{s3_path}; nothing to do')
        return

    size = array_size or min(n_files, aws.BATCH_ARRAY_MAX_SIZE)
    job_id = aws.start_compress_array_job(cfg.s3_bucket, index_name, s3_path, size, threads)
    console.print(f'{aws.COMPRESS_ARRAY_JOB_DEFINITION} started with id {job_id}: '
                  f'{size} children for {n_files} json files')
    if no_wait:
        return

    status, summary = aws.wait_for_array_job(job_id)
    console.print(f'{aws.COMPRESS_ARRAY_JOB_DEFINITION} {job_id} {status}; children: {summary}')
    if status != 'SUCCEEDED':
        console.print('Re-run the same command to retry only the unfinished files; failed '
                       'children are listed under the parent job in the Batch console.')
        sys.exit(1)


def validate_job_type(ctx, param, value):
    job_types = [job.name for job in BgzipJobType]
    if value not in job_types:
        raise click.BadParameter(f"Job type must be one of {', '.join(job_types)}")
    return getattr(BgzipJobType, value)


def convert_cli_arg_to_list(value):
    if not value:
        return None

    # For multiple=True options, Click returns a tuple of values
    if isinstance(value, tuple):
        result = []
        for v in value:
            # Each value could be comma-separated
            if v and ',' in v:
                result.extend([item.strip() for item in v.split(',')])
            elif v:
                result.append(v.strip())
        return result
    # For single string values
    elif isinstance(value, str) and ',' in value:
        return [item.strip() for item in value.split(',')]
    # For single value
    elif value:
        return [value.strip()]

    return None


@click.command(name='bulk-compression-management')
@click.option('--include', multiple=True, default=None,
              help="List of index names to include for processing. E.g. --include=name1,name2")
@click.option('--exclude', multiple=True, default=None,
              help="List of index names to exclude from processing. E.g. --exclude=name1,name2")
@click.option('--job-type', type=str, required=True, callback=validate_job_type,
              help="Type of job to perform. Must be one of COMPRESS, DECOMPRESS, DELETE_JSON")
@click.option('--wait-for-completion/--no-wait', is_flag=True, default=True,
              help="Wait for all AWS batch jobs to complete before exiting")
@click.pass_obj
def cli_bulk_compression_management(cfg, include, exclude, job_type, wait_for_completion):
    engine = migrate.migrate(cfg)
    indexes = index.Index.list_indexes(engine, False)

    # Debug information
    console.print(f"Raw include: {include}")
    console.print(f"Raw exclude: {exclude}")

    inclusion_list = convert_cli_arg_to_list(include)
    exclusion_list = convert_cli_arg_to_list(exclude)

    console.print(f"Processed inclusion list: {inclusion_list}")
    console.print(f"Processed exclusion list: {exclusion_list}")
    console.print(f"Wait for completion: {wait_for_completion}")

    job_ids = []
    console.print(f"Starting {job_type.value} jobs for selected indexes...")

    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
        futures = []
        for i in indexes:
            if (inclusion_list is None or i.name in inclusion_list) and (
                exclusion_list is None or i.name not in exclusion_list):
                futures.append(
                    executor.submit(check_index_and_launch_job, cfg, i.name, i.s3_prefix, job_type, return_job_id=True))

        # collect all job IDs
        for future in concurrent.futures.as_completed(futures):
            try:
                job_id = future.result()
                if job_id:
                    job_ids.append(job_id)
                    console.print(f"Successfully queued job {job_id}")
            except Exception as e:
                console.print(f"Error launching job: {str(e)}")

    if job_ids and wait_for_completion:
        console.print(f"Launched {len(job_ids)} jobs. Waiting for completion...")
        console.print(f"Job IDs to monitor: {job_ids}")

        initial_wait = 90
        check_interval = 30
        console.print(f"Waiting initial {initial_wait} seconds before checking status...")
        time.sleep(initial_wait)

        # Check all jobs until they're complete
        iteration = 1
        while job_ids:
            console.print(f"Status check iteration {iteration}, {len(job_ids)} jobs remaining")
            for job_id in list(job_ids):  # Create a copy to safely modify during iteration
                try:
                    status = aws.get_bgzip_job_status(job_id)
                    console.print(f'{job_type} job, id: {job_id} status: {status}')
                    if status in ['SUCCEEDED', 'FAILED']:
                        console.print(f'{job_type} job {job_id} finished with status: {status}')
                        job_ids.remove(job_id)
                except Exception as e:
                    console.print(f"Error checking status for job {job_id}: {str(e)}")

            if job_ids:  # Only sleep if there are still jobs running
                console.print(f"Waiting {check_interval} seconds before next status check...")
                time.sleep(check_interval)

            iteration += 1

        console.print("All jobs completed.")


@click.command(name='decompress')
@click.argument('index_name')
@click.argument('prefix')
@click.option('--workers', '-w', type=int, default=60)
@click.pass_obj
def cli_decompress(cfg, index_name, prefix, workers):
    check_index_and_launch_job(cfg, index_name, prefix, BgzipJobType.DECOMPRESS,
                               additional_parameters={'workers': workers})


@click.command(name='remove-uncompressed-files')
@click.argument('index_name')
@click.argument('prefix')
@click.pass_obj
def cli_remove_uncompressed_files(cfg, index_name, prefix):
    check_index_and_launch_job(cfg, index_name, prefix, BgzipJobType.DELETE_JSON)


def is_index_prefix_valid(cfg, idx: str, prefix: str):
    engine = migrate.migrate(cfg)
    selected_index = [i for i in index.Index.lookup_all(engine, idx) if i.s3_prefix == prefix]
    return len(selected_index) == 1


def check_index_and_launch_job(cfg, index_name, prefix, job_type, additional_parameters=None, return_job_id=False):
    try:
        if is_index_prefix_valid(cfg, index_name, prefix):
            try:
                job_id = aws.start_batch_job(cfg.s3_bucket, index_name, cfg.s3_path(prefix), job_type.value, additional_parameters=additional_parameters)
                console.print(f'{job_type} started with id {job_id}')

                if return_job_id:
                    return job_id
                else:
                    # For backward compatibility with existing command usage
                    start_and_monitor_aws_batch_job(cfg.s3_bucket, job_type, index_name, cfg.s3_path(prefix),
                                                  additional_parameters=additional_parameters, job_id=job_id)
                    return None
            except Exception as e:
                console.print(f'Error starting job for index {index_name} with prefix {prefix}: {str(e)}')
                return None
        else:
            console.print(f'Could not find unique index with name {index_name} and prefix {prefix}, skipping')
            return None
    except Exception as e:
        console.print(f'Unexpected error for index {index_name}: {str(e)}')
        return None


def start_and_monitor_aws_batch_job(s3_bucket: str, job_type: BgzipJobType, index_name: str, s3_path: str,
                                    initial_wait: int = 90, check_interval: int = 30,
                                    additional_parameters: dict = None, job_id: str = None):
    try:
        # Start a job if job_id is not provided
        if job_id is None:
            job_id = aws.start_batch_job(s3_bucket, index_name, s3_path, job_type.value, additional_parameters=additional_parameters)
            console.print(f'{job_type} started with id {job_id}')
            console.print(f'Waiting {initial_wait} seconds before checking status...')
            time.sleep(initial_wait)

        # Monitor the job until completion or max retries
        max_retries = 5
        retry_count = 0

        while True:
            try:
                status = aws.get_bgzip_job_status(job_id)

                if status is None:
                    retry_count += 1
                    if retry_count >= max_retries:
                        console.print(f'Error: Could not get status for {job_type} job {job_id} after {max_retries} attempts, giving up')
                        break
                    console.print(f'Warning: Could not get status for {job_type} job {job_id}, retrying ({retry_count}/{max_retries})...')
                    time.sleep(check_interval)
                    continue

                retry_count = 0  # Reset retry count on successful status check
                console.print(f'{job_type} job, id: {job_id} status: {status}')

                if status == 'SUCCEEDED':
                    console.print(f'{job_type} job {job_id} succeeded')
                    break
                elif status == 'FAILED':
                    console.print(f'{job_type} job {job_id} failed')
                    break

                console.print(f'Waiting {check_interval} seconds before next status check...')
                time.sleep(check_interval)

            except Exception as e:
                console.print(f'Error checking job status: {str(e)}')
                retry_count += 1
                if retry_count >= max_retries:
                    console.print(f'Error: Failed to check job status after {max_retries} attempts, giving up')
                    break
                time.sleep(check_interval)

    except Exception as e:
        console.print(f'Error in start_and_monitor_aws_batch_job: {str(e)}')


@click.command(name='update-compressed-status')
@click.argument('index_name')
@click.argument('prefix')
@click.option('--compressed', '-c', is_flag=True)
@click.pass_obj
def update_compressed_status(cfg, index_name, prefix, compressed):
    if not is_index_prefix_valid(cfg, index_name, prefix):
        console.print(f'Could not find unique index with name {index_name} and prefix {prefix}, quitting')
        return
    console.print(f'Updating compressed status of index {index_name} with prefix {prefix} to {compressed}')
    index.Index.set_compressed(migrate.migrate(cfg), index_name, prefix, compressed)


@click.command(name='query')
@click.argument('index_name')
@click.argument('q', nargs=-1)
@click.pass_obj
def cli_query(cfg, index_name, q):
    engine = migrate.migrate(cfg)
    i = index.Index.lookup(engine, index_name, len(q))

    # query the index
    reader = query.fetch(cfg, engine, i, q)

    # dump all the records
    for record in reader.records:
        console.print(orjson.dumps(record).decode('utf-8'))


@click.command(name='all')
@click.argument('index_name')
@click.pass_obj
def cli_all(cfg, index_name):
    engine = migrate.migrate(cfg)
    idxs = index.Index.lookup_all(engine, index_name)

    # read all records
    for idx in idxs:
        reader = query.fetch_all(cfg, idx)

        # lookup the table class from the schema
        for record in reader.records:
            console.print(orjson.dumps(record).decode('utf-8'))


@click.command(name='count')
@click.argument('index_name')
@click.argument('q', nargs=-1)
@click.pass_obj
def cli_count(cfg, index_name, q):
    engine = migrate.migrate(cfg)
    i = index.Index.lookup(engine, index_name, len(q))

    # query the index
    count = query.count(cfg, engine, i, q)
    console.print(count)


@click.command(name='match')
@click.argument('index_name')
@click.argument('q', nargs=-1)
@click.pass_obj
def cli_match(cfg, index_name, q):
    engine = migrate.migrate(cfg)
    i = index.Index.lookup(engine, index_name, len(q))

    # lookup the table class from the schema
    try:
        for obj in query.match(cfg, engine, i, q):
            console.print(obj)
    except AssertionError:
        console.log(f'Index {index_name} is not indexed by value!')


@click.command(name='build-schema')
@click.option('--save', '-s', is_flag=True)
@click.option('--out', '-o', type=str, default=None)
@click.argument('indexes', nargs=-1)
@click.pass_obj
def cli_build_schema(cfg, save, out, indexes):
    engine = migrate.migrate(cfg)

    # attempt to build the graphql object class for this index
    schema = ql.build_schema(cfg, engine, subset=indexes)

    # file the output the schema to
    out_file = out or cfg.graphql_schema

    # special case: allow asserting output to stdout (via --out "-")
    if out_file == '-':
        out_file = None

    # output the schema to a string
    schema_str = graphql.utilities.print_schema(schema)

    # output the schema to a file
    if save and out_file:
        logging.info('Writing schema to %s...', out_file)

        # write the schema file
        with open(out_file, mode='w') as fp:
            print(schema_str, file=fp)
    else:
        print(schema_str)


# initialize the cli
cli.add_command(cli_serve)
cli.add_command(cli_export)
cli.add_command(cli_create)
cli.add_command(cli_swap)
cli.add_command(cli_list)
cli.add_command(cli_index)
cli.add_command(cli_query)
cli.add_command(cli_all)
cli.add_command(cli_count)
cli.add_command(cli_match)
cli.add_command(cli_build_schema)
cli.add_command(cli_compress)
cli.add_command(cli_compress_array)
cli.add_command(update_compressed_status)
cli.add_command(cli_decompress)
cli.add_command(cli_remove_uncompressed_files)
cli.add_command(cli_bulk_compression_management)


def main():
    """
    CLI entry point.
    """
    logging.basicConfig(
        level=logging.INFO,
        format='%(message)s',
        handlers=[rich.logging.RichHandler(console=console)],
    )

    # load the default .env file
    dotenv.load_dotenv()

    # disable info logging for 3rd party modules
    logging.getLogger('botocore').setLevel(logging.CRITICAL)
    logging.getLogger('boto3').setLevel(logging.CRITICAL)

    # install mysql drivers
    pymysql.install_as_MySQLdb()

    # run
    try:
        cli()
    except ValueError as ex:
        logging.error(ex)
    except RuntimeError as ex:
        logging.error(ex)
    except AssertionError as ex:
        logging.error(ex)


if __name__ == '__main__':
    main()
