import concurrent.futures
import re

from sqlalchemy import text

from .locus import Locus, parse_region_string
from .reader import MultiRecordReader, RecordReader, RecordSource
from .s3 import list_objects


def fetch(config, engine, index, q, restricted=None, start_source_index=0, start_byte_offset=0):
    """
    Use the table schema to determine the type of query to execute. Returns
    a RecordReader of all the results.
    """
    if len(q) != index.schema.arity:
        raise ValueError(f'Arity mismatch for index schema "{index.schema}"')

    # execute the query and fetch the records from s3
    return _run_query(config, engine, index, q, restricted, start_source_index, start_byte_offset)


def fetch_multi(executor, config, engine, index, queries, restricted=None):
    """
    Run multiple queries in parallel and chain the readers returned
    into a single reader.
    """
    jobs = [executor.submit(fetch, config, engine, index, q, restricted) for q in queries]

    # wait for them to complete and get the readers for each
    done = concurrent.futures.as_completed(jobs)
    readers = [d.result() for d in done]

    # chain the records together
    return MultiRecordReader(readers)


def is_data_object(s3_object):
    """
    Whether an object listed under an index's prefix holds its records.
    bioindex's compressed-index workflow writes a bgzip index file alongside
    each data file (.json.gz.gzi or .json.gz.gzi.gz). S3 listing returns
    everything under the prefix, so without this filter the reader would
    try to parse the bgzip index as JSON records and fail.
    """
    key = s3_object['Key']
    return not (key.endswith('.gzi') or key.endswith('.gzi.gz'))


def fetch_all(config, index, restricted=None, key_limit=None, start_source_index=0, start_byte_offset=0):
    """
    Scans for all the S3 files in the schema and creates a dummy cursor
    to read all the records from all the files. Returns a RecordReader
    of the results.
    """
    s3_objects = list_objects(config.s3_bucket, config.s3_path(index.s3_prefix), max_keys=key_limit)

    # arbitrarily limit the number of keys
    if key_limit:
        s3_objects = [o[1] for o in zip(range(key_limit), s3_objects)]

    s3_objects = filter(is_data_object, s3_objects)

    # create a RecordSource for each object
    sources = [RecordSource.from_s3_object(obj) for obj in s3_objects]

    # create the reader object, begin reading the records
    return RecordReader(config, sources, index, restricted=restricted,
                        start_source_index=start_source_index, start_byte_offset=start_byte_offset)


def fetch_keys(engine, index, columns, restricted=None, key_limit=None):
    """
    Fetch all unique keys from schema index (e.g. to fill a self-updating dropdown menu)
    """
    if not index.built:
        raise ValueError(f'Index "{index.name}" is not built')

    if columns is None:
        column_name_str = ', '.join([f'`{col}`' for col in index.schema.key_columns])
    else:
        column_name_str = ', '.join([f'`{col}`' for col in index.schema.key_columns if col in columns])

    sql = (
        f'SELECT DISTINCT {column_name_str} '
        f'FROM `{index.table}`'
    )

    with engine.connect() as conn:
        cursor = conn.execute(text(sql))
        return [list(row) for row in cursor.fetchall()]


def count(config, engine, index, q):
    """
    Estimate the number of records that will be returned by a query.
    """
    reader = fetch_all(config, index) if len(q) == 0 else _run_query(config, engine, index, q, None)

    return estimate_count(reader)


def estimate_count(reader):
    """
    Estimate how many records a reader will yield, by sampling its first few.
    Split from `count` so a caller that builds its own reader can size it the
    same way.
    """
    # read a couple hundred records to get the total bytes read
    records = list(zip(range(500), reader.records))

    # if less than N records read, that's how many there are exactly
    if reader.at_end:
        return reader.count

    # get the % of bytes read to estimate the total number of records
    return int(len(records) * reader.bytes_total / reader.bytes_read)


def match(config, engine, index, q, after=None, limit=None):
    """
    Return distinct keys matching the query, in BINARY (byte) order.

    Keyset pagination: pass `after` (the previous page's last key) to resume
    strictly past it, and `limit` to bound the page. The cursor comparison and
    the ordering both use BINARY so the order is total and case-sensitive —
    this is what lets /cont resume correctly. A case-insensitive collation (or
    no ORDER BY) desyncs the cursor and returns duplicate keys.

    If the final column being indexed is a locus, it is an error and no keys
    will be returned.
    """
    if not 0 < len(q) <= len(index.schema.key_columns):
        raise ValueError(f'Too few/many keys for index schema "{index.schema}"')

    # ensure the index is built
    if not index.built:
        raise ValueError(f'Index "{index.name}" is not built')

    # which column will be returned?
    distinct_column = index.schema.key_columns[len(q) - 1]

    # exact match on the leading key columns; LIKE on the final column
    tests = [f'`{k}` = :{k}' for k in index.schema.key_columns[:len(q) - 1]]
    tests.append(f'`{distinct_column}` LIKE :{distinct_column}')

    # keyset cursor: resume strictly after the previous page's last key (BINARY
    # so it matches the ORDER BY BINARY below).
    if after is not None:
        tests.append(f'BINARY `{distinct_column}` > :__after')

    # build the SQL statement (DISTINCT replaces the old per-row dedup loop)
    sql = (
        f'SELECT DISTINCT `{distinct_column}` FROM `{index.table}` '
        f'USE INDEX (`schema_idx`) '
    )
    if len(tests) > 0:
        sql += f'WHERE {" AND ".join(tests)} '
    sql += f'ORDER BY BINARY `{distinct_column}` ASC '
    if limit is not None:
        # limit is the page size / budget — an int we control, not user input
        sql += f'LIMIT {int(limit)} '

    # create the match pattern
    pattern = '%' if q[-1] in ['_', '*'] else re.sub(r'_|%|$', lambda m: f'%{m.group(0)}', q[-1])

    # fetch the page (buffered: the LIMIT bounds it, so no streaming cursor is
    # left half-read for the connection pool to drain on its next use)
    with engine.connect() as conn:
        params = dict(zip(index.schema.key_columns, q[:-1]))
        params.update({distinct_column: pattern})
        if after is not None:
            params['__after'] = after
        rows = conn.execute(text(sql), params).fetchall()

    return [r[0] for r in rows]


def _run_query(config, engine, index, q, restricted, start_source_index=0, start_byte_offset=0):
    """
    Construct a SQL query to fetch S3 objects and byte offsets. Run it and
    return a RecordReader to the results.
    """
    record_filter = None

    # validate the index
    if not index.built:
        raise ValueError(f'Index "{index.name}" is not built')

    # build the query
    sql = (
        f'SELECT `__Keys`.`key`, MIN(`start_offset`), MAX(`end_offset`) '
        f'FROM `{index.table}` '
        f'INNER JOIN `__Keys` '
        f'ON `__Keys`.`id` = `{index.table}`.`key` '
        f'WHERE {index.schema.sql_filters} '
        f'GROUP BY `key` '
        f'ORDER BY `key` ASC'
    )

    # query parameter list
    query_params = q
    escaped_column_names = [col.replace("|", "_") for col in index.schema.schema_columns]
    # if the schema has a locus, parse the query parameter
    if index.schema.has_locus:
        if index.schema.locus_is_template:
            chromosome, start, stop = index.schema.locus_class(q[-1]).region()
        else:
            chromosome, start, stop = parse_region_string(q[-1], config)

        # positions are stepped, and need to be between stepped ranges
        step = index.schema.locus_step
        step_start = (start // step) * step
        step_stop = (stop // step) * step

        # replace the last query parameter with the locus
        query_params = dict(zip(escaped_column_names, q[:-1]))
        query_params.update({"chromosome": chromosome, "start_pos": step_start, "end_pos": step_stop})

        # match templated locus or overlapping loci
        def overlaps(row):
            if index.schema.locus_is_template:
                return row[index.schema.locus_columns[0]] == q[-1]

            return index.schema.locus_of_row(row).overlaps(chromosome, start, stop)

        # filter records read by locus
        record_filter = overlaps

    with engine.connect() as conn:
        if isinstance(query_params, list):
            query_params = dict(zip(escaped_column_names, query_params))
        cursor = conn.execute(text(sql), query_params)
        rows = cursor.fetchall()

        # create a RecordSource for each entry in the database
        sources = [RecordSource(*row) for row in rows]

        # create the reader
        return RecordReader(
            config,
            sources,
            index,
            record_filter=record_filter,
            restricted=restricted,
            start_source_index=start_source_index,
            start_byte_offset=start_byte_offset,
        )
