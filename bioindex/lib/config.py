import functools
import logging
import os
import sys
import urllib

from .aws import describe_rds_instance, secret_lookup
from .locus import RegionLocus
from .utils import read_gff


_TRUE_WORDS = {'true', 'yes', '1', 'on'}
_FALSE_WORDS = {'false', 'no', '0', 'off'}


def parse_bool(key, val):
    """
    Read an opt-in flag. A flag that is not clearly true or false is an error,
    because silently treating a typo as off would hide a disabled endpoint.
    """
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        word = val.strip().lower()
        if word in _TRUE_WORDS:
            return True
        if word in _FALSE_WORDS:
            return False
    raise ValueError(f"{key} must be true or false, got {val!r}")


def config_var(type=str, default=None):
    """
    Wrap a property that returns a string so that it reads from
    various places where that value may be set.
    """
    def decorator(f):
        def wrapper(self):
            key = f(self)
            val = (self._overrides if self._overrides is not None else os.environ).get(key, default)

            # cast to the appropriate type; a setting read from yaml rather
            # than the environment may already be a list or a bool
            if type == list:
                if not val:
                    return []
                return val.split(',') if isinstance(val, str) else list(val)
            elif type == bool:
                return parse_bool(key, val)
            else:
                return val and type(val)

        return wrapper
    return decorator


def common_setting(configs, attr):
    """
    Return a setting that must be identical across every portal served by
    one process, so a per-portal value cannot silently diverge.
    """
    values = [getattr(c, attr) for c in configs]
    if not values:
        return None
    if any(v != values[0] for v in values[1:]):
        raise RuntimeError(f"{attr} differs between portals; set it once in envs/<env>.yaml")
    return values[0]


class Config:
    """
    Configuration file.
    """

    def __init__(self, _overrides=None, **kwargs):
        """
        Loads the configuration file using environment.
        """
        self._overrides = _overrides
        try:
            # settings given explicitly are complete; never fall back to the environment
            if self._overrides is None:
                # use keyword arguments if environment not yet set
                Config.set_default_env(kwargs)

            # validate required settings
            assert self.s3_bucket, 'BIOINDEX_S3_BUCKET not set in the environment'
            assert self.rds_config, 'BIOINDEX_RDS_SECRET nor BIOINDEX_RDS_INSTANCE set in the environment'
            assert self.bio_schema, 'BIOINDEX_BIO_SCHEMA not set in the environment'
        except AssertionError as ex:
            logging.error(ex)
            sys.exit(-1)

        # read the opt-in flags eagerly so a malformed value fails at startup
        self._validate_flags()

    def _validate_flags(self):
        self.mcp_enabled
        self.exports_enabled

    @classmethod
    def from_dict(cls, env):
        """
        Build a config from an explicit dict of settings rather than from
        the process environment, so one process can serve many portals.
        """
        return cls(_overrides=dict(env))

    @staticmethod
    def set_default_env(env):
        """
        Set environment variables, but only if not already set.
        """
        for k, v in env.items():
            if not os.getenv(k):
                os.environ[k] = v

    @functools.cached_property
    def rds_config(self):
        """
        Builds the RDS configuration from the environment.
        """
        if self.rds_secret:
            secret = secret_lookup(self.rds_secret)
            assert secret, f'Failed to lookup secret {self.rds_secret}'

            # set the name of the RDS instance
            secret['name'] = secret.pop('dbInstanceIdentifier')
            return secret

        # no instance specified
        if not self.rds_instance:
            return None

        # ensure the username and password are both set
        assert self.rds_username, 'BIOINDEX_RDS_USERNAME is not set in the environment'
        assert self.rds_password, 'BIOINDEX_RDS_PASSWORD is not set in the environment'

        # use the instance name to look up information
        instance = describe_rds_instance(self.rds_instance)

        # return the configuration
        return {
            'username': self.rds_username,
            'password': self.rds_password,
            **instance,
        }

    @functools.cached_property
    def portal_rds_config(self):
        """
        Builds the RDS configuration from the environment.
        """
        if self.portal_rds_secret:
            secret = secret_lookup(self.portal_rds_secret)
            assert secret, f'Failed to lookup secret {self.portal_rds_secret}'

            # set the name of the RDS instance
            secret['name'] = secret.pop('dbInstanceIdentifier')
            return secret
        else:
            return self.rds_config


    @functools.cached_property
    def genes_dict(self):
        """
        Builds a dictionary of genes.
        """
        genes = dict()
        logging.info('Building gene dictionary...')

        if not self.genes_uri:
            logging.warn('No BIOINDEX_GENES_URI; no gene dictionary built...')
            return genes

        # if a local file, just use the path, otherwise the entire uri
        uri = urllib.parse.urlparse(self.genes_uri)
        if not uri.scheme or uri.scheme == 'file':
            uri = uri.path

        # open the file, which may be remote
        for chromosome, source, typ, start, end, attributes in read_gff(uri):
            region = RegionLocus(chromosome, start, end)
            symbol = attributes.get('ID') or attributes.get('Name')
            alias = attributes.get('Alias')

            # add to the gene dictionary
            if symbol:
                genes[symbol.upper()] = region

            # add any aliases as well
            if alias:
                for symbol in alias.split(','):
                    genes[symbol.strip().upper()] = region

        return genes

    @property
    @config_var()
    def s3_bucket(self):
        return 'BIOINDEX_S3_BUCKET'

    @property
    @config_var()
    def s3_subdir(self):
        return "BIOINDEX_S3_SUBDIR"

    def s3_path(self, path):
        if self.s3_subdir is None:
            return path
        else:
            return f'{self.s3_subdir}/{path}'

    @property
    @config_var()
    def rds_secret(self):
        return 'BIOINDEX_RDS_SECRET'

    @property
    @config_var()
    def portal_rds_secret(self):
        return 'BIOINDEX_PORTAL_RDS_SECRET'

    @property
    @config_var(default='rsidmapping_v2')
    def variant_dynamodb_table(self):
        return 'BIOINDEX_VARIANT_DYNAMODB_TABLE'

    @property
    @config_var()
    def rds_instance(self):
        return 'BIOINDEX_RDS_INSTANCE'

    @property
    @config_var()
    def rds_username(self):
        return 'BIOINDEX_RDS_USERNAME'

    @property
    @config_var()
    def rds_password(self):
        return 'BIOINDEX_RDS_PASSWORD'

    @property
    @config_var()
    def lambda_function(self):
        return 'BIOINDEX_LAMBDA_FUNCTION'

    @property
    @config_var(default='bio')
    def bio_schema(self):
        return 'BIOINDEX_BIO_SCHEMA'

    @property
    @config_var()
    def portal_schema(self):
        return 'BIOINDEX_PORTAL_SCHEMA'

    @property
    @config_var(default='schema.graphql')
    def graphql_schema(self):
        return 'BIOINDEX_GRAPHQL_SCHEMA'

    @property
    @config_var(default=1 * 1024 * 1024, type=int)
    def response_limit(self):
        return 'BIOINDEX_RESPONSE_LIMIT'

    @property
    @config_var(default=100 * 1024 * 1024, type=int)
    def response_limit_max(self):
        return 'BIOINDEX_RESPONSE_LIMIT_MAX'

    @property
    @config_var(default=100, type=int)
    def match_limit(self):
        return 'BIOINDEX_MATCH_LIMIT'

    @property
    @config_var(default=10, type=float)
    def script_timeout(self):
        return 'BIOINDEX_SCRIPT_TIMEOUT'

    @property
    @config_var(default='genes/genes.gff.gz')
    def genes_uri(self):
        return 'BIOINDEX_GENES_URI'

    @property
    @config_var(type=list)
    def compressed_indices(self):
        return 'BIOINDEX_COMPRESSED_INDICES'

    @property
    @config_var(default=False, type=bool)
    def mcp_enabled(self):
        return 'BIOINDEX_MCP_ENABLED'

    @property
    @config_var(default=False, type=bool)
    def exports_enabled(self):
        return 'BIOINDEX_EXPORTS_ENABLED'

    @property
    @config_var(default=50 * 1024 * 1024, type=int)
    def mcp_scan_bytes(self):
        return 'BIOINDEX_MCP_SCAN_BYTES'

    @property
    @config_var(default=20, type=float)
    def mcp_scan_seconds(self):
        return 'BIOINDEX_MCP_SCAN_SECONDS'

    @property
    @config_var(default=500, type=int)
    def mcp_max_string(self):
        return 'BIOINDEX_MCP_MAX_STRING'

    @property
    @config_var(default=64 * 1024, type=int)
    def mcp_max_result_bytes(self):
        return 'BIOINDEX_MCP_MAX_RESULT_BYTES'

    @property
    @config_var(default=2, type=int)
    def mcp_concurrency(self):
        return 'BIOINDEX_MCP_CONCURRENCY'

    @property
    @config_var(default=5, type=float)
    def mcp_busy_wait_seconds(self):
        return 'BIOINDEX_MCP_BUSY_WAIT_SECONDS'

    # Export settings are process-wide, like the MCP limits. They are returned
    # raw: the export service factory decides which store and runner values it
    # accepts, so a typo surfaces where the choice is acted on.

    @property
    @config_var()
    def export_store(self):
        return 'BIOINDEX_EXPORT_STORE'

    @property
    @config_var()
    def export_bucket(self):
        return 'BIOINDEX_EXPORT_BUCKET'

    @property
    @config_var(default='exports')
    def export_prefix(self):
        return 'BIOINDEX_EXPORT_PREFIX'

    @property
    @config_var()
    def export_local_dir(self):
        return 'BIOINDEX_EXPORT_LOCAL_DIR'

    @property
    @config_var(default=3600, type=int)
    def export_url_ttl(self):
        return 'BIOINDEX_EXPORT_URL_TTL'

    # no default: a store other than a local directory needs it named, or the
    # web tasks would run every export themselves
    @property
    @config_var()
    def export_runner(self):
        return 'BIOINDEX_EXPORT_RUNNER'

    @property
    @config_var()
    def export_job_queue(self):
        return 'BIOINDEX_EXPORT_JOB_QUEUE'

    @property
    @config_var()
    def export_job_definition(self):
        return 'BIOINDEX_EXPORT_JOB_DEFINITION'

    @property
    @config_var(default=20 * 1024 ** 3, type=int)
    def export_max_bytes(self):
        return 'BIOINDEX_EXPORT_MAX_BYTES'

    @property
    @config_var(default=20, type=int)
    def export_max_queued(self):
        return 'BIOINDEX_EXPORT_MAX_QUEUED'

    @property
    @config_var(default=500 * 1024 ** 3, type=int)
    def export_daily_bytes(self):
        return 'BIOINDEX_EXPORT_DAILY_BYTES'

    @property
    @config_var()
    def export_budget_table(self):
        return 'BIOINDEX_EXPORT_BUDGET_TABLE'

    @property
    @config_var()
    def export_cf_domain(self):
        return 'BIOINDEX_EXPORT_CF_DOMAIN'

    @property
    @config_var()
    def export_cf_key_id(self):
        return 'BIOINDEX_EXPORT_CF_KEY_ID'

    @property
    @config_var()
    def export_cf_private_key_secret(self):
        return 'BIOINDEX_EXPORT_CF_PRIVATE_KEY_SECRET'
