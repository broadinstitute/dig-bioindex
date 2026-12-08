import contextlib
import logging
import os

import anyio.to_thread
import fastapi
import pymysql

from .api import bio
from .api import enrichr
from .api import export
from .api import health
from .api import portal
from .api import raw
from .api.mcp import McpDispatcher, build_mcp_apps
from .lib import config
from .lib.exports import build_export_service
from .lib.portal_loader import build_portal_context, build_portal_contexts
from .lib.portal_registry import get_registry, init_registry
from .middleware.portal import PortalResolveMiddleware

from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

pymysql.install_as_MySQLdb()


def _init_registry_from_env():
    """
    With BIOINDEX_CONFIG_DIR set, serve every portal defined for BIOINDEX_ENV
    out of that directory. Without it, serve a single portal configured from
    the environment - the local `--env-file` workflow - named by
    BIOINDEX_PORTAL_NAME.
    """
    config_dir = os.environ.get('BIOINDEX_CONFIG_DIR')

    if not config_dir:
        name = os.environ.get('BIOINDEX_PORTAL_NAME', 'local')
        contexts = [build_portal_context(config.Config(), name)]
    else:
        env = os.environ.get('BIOINDEX_ENV')

        if not env:
            raise RuntimeError('BIOINDEX_ENV is not set; it names the file at '
                               '<BIOINDEX_CONFIG_DIR>/envs/<env>.yaml (e.g. qa, prod)')
        if not os.path.isdir(config_dir):
            raise RuntimeError(f"BIOINDEX_CONFIG_DIR '{config_dir}' is not a directory; it should "
                               f'contain portals/*.yaml and envs/{env}.yaml')

        contexts = build_portal_contexts(config_dir, env)
        if not contexts:
            raise RuntimeError(f"No portals loaded from '{config_dir}' for env '{env}'; expected at "
                               f"least one portals/*.yaml with an 'envs.{env}' block")

    init_registry(contexts)
    logging.info('Loaded %d portal(s): %s', len(contexts), ', '.join(c.name for c in contexts))


def _configure_thread_pool():
    """
    Size the pool that runs the sync handlers. Every S3 read and database
    round-trip occupies one of its threads for the whole call, so the ceiling
    is really how many slow requests a worker can have in flight. anyio
    defaults to 40; BIOINDEX_THREAD_POOL moves it per environment.
    """
    threads = int(os.environ.get('BIOINDEX_THREAD_POOL', '40'))
    anyio.to_thread.current_default_thread_limiter().total_tokens = threads
    logging.info('Thread pool sized to %d', threads)


# the MCP apps exist only once the registry does, so the route is fixed here
# and the lifespan fills in what it dispatches to
mcp_dispatcher = McpDispatcher()


@contextlib.asynccontextmanager
async def lifespan(app):
    """
    Build the portal registry, the export service the portals share, and the
    MCP servers of the portals that opted in, before serving; stop the MCP
    servers and drop the connection pools on the way out. A bad MCP or export
    setting fails startup rather than the first call.
    """
    _init_registry_from_env()
    _configure_thread_pool()

    # first, because the MCP tools of the portals that export are built around it
    export_service = build_export_service(get_registry())
    app.state.export_service = export_service

    try:
        mcp_apps = build_mcp_apps(get_registry(), export_service)

        # an MCP app serves nothing until its session manager is running
        async with contextlib.AsyncExitStack() as stack:
            for mcp_server, _ in mcp_apps.values():
                await stack.enter_async_context(mcp_server.session_manager.run())

            mcp_dispatcher.apps = {name: http_app for name, (_, http_app) in mcp_apps.items()}
            try:
                yield
            finally:
                mcp_dispatcher.apps = {}
    finally:
        # the app outlives its lifespan in tests, which start it again
        app.state.export_service = None

    for ctx in get_registry():
        ctx.engine.dispose()
        if ctx.portal:
            ctx.portal.dispose()


# create web server
app = fastapi.FastAPI(title='BioIndex', redoc_url=None, lifespan=lifespan)

# paths served by the process itself rather than by one of its portals
RESERVED = ('health', 'ready', 'static', 'docs', 'openapi.json')

# compress a body worth compressing for any client that asks (Cloudflare
# does). Level 6 is where gzip stops paying for its CPU; anything already
# encoded, such as a gzipped S3 object, is passed through untouched.
#
# Innermost on purpose: the portal middleware below streams whatever it
# wraps, and a streamed body has no size, so gzip outside it would chunk
# every response - health probes included - and never send Content-Length.
# The cost is that the access log's response_bytes is now the wire size.
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=6)

# the leading path segment selects the portal for every api route
app.add_middleware(PortalResolveMiddleware, reserved_prefixes=RESERVED)

# all the various routers for each api
app.include_router(bio.router, prefix='/api/bio', tags=['bio'])
app.include_router(export.router, prefix='/api/bio', tags=['export'])
app.include_router(portal.router, prefix='/api/portal', tags=['portal'])
app.include_router(raw.router, prefix='/api/raw', tags=['raw'])
app.include_router(enrichr.router, prefix='/api/enrichr', tags=['enrichr'])

# load balancer probes; not portal-scoped
app.include_router(health.router, tags=['health'])

# /<portal>/mcp. The dispatcher is a plain ASGI app, so the route hands it the
# request as it is, and the MCP app sees the /mcp path it expects. add_route,
# not app.router.routes: FastAPI treats that list as internal since 0.137.
app.add_route('/mcp', mcp_dispatcher, methods=['GET', 'POST', 'DELETE'])

# enable cross-origin resource sharing
app.add_middleware(
    CORSMiddleware,
    allow_origins=['*'],
    allow_credentials=True,
    allow_methods=['*'],
    allow_headers=['*'],
)
# serve static content
app.mount('/static', StaticFiles(directory="web/static"), name="static")


@app.get('/')
def index(request: fastapi.Request):
    """
    SPA demonstration page.

    PortalResolveMiddleware rewrites /<portal>/ to /, so this one route serves
    every portal root. The bare server root resolves no portal, and the page's
    relative API calls would have nothing to query, so it stays a 404.
    """
    if getattr(request.state, 'portal_ctx', None) is None:
        raise fastapi.HTTPException(status_code=404, detail='Not Found')
    return FileResponse('web/index.html')
