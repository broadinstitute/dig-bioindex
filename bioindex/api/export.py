"""
The export routes: start an export, or ask after one by its id.

The service does the work, and answers in a payload whose `status` says how it
went; this layer only turns that into the HTTP status a client can act on, and
a caller's mistake into a 400. Nothing here is cacheable: a ready export holds
a signed URL that expires, and a pending one is ready a moment later.

The handlers are plain functions, run in FastAPI's thread pool, because the
service reads and writes S3 and talks to Batch, and none of that may block the
event loop. A failure of the store or runner is not caught: the portal
middleware logs it and answers 500 with a request id.
"""
import fastapi
from pydantic import BaseModel, ConfigDict

from ..lib.agent_tools import ToolInputError
from ..lib.exports import NOT_ENABLED
from ..middleware.portal import get_portal_ctx
from .agent_models import WhereClause, where_dicts

router = fastapi.APIRouter()

NO_STORE = {'Cache-Control': 'no-store'}

# how long a client is asked to wait before it retries a busy service
RETRY_AFTER_SECONDS = 30

STATUS_CODES = {
    'ready': 200,
    'pending': 202,
    'busy': 503,
    'failed': 502,
    'unknown': 404,
}

# a refusal is mapped on which cap it was, never on the words of its reason
REFUSAL_CODES = {
    'size': 413,
    'daily_budget': 429,
}


class ExportRequest(BaseModel):
    """
    What to export, as a query would say it. With no keys it is the whole
    index; where filters the records and fields picks the columns.
    """
    model_config = ConfigDict(extra='forbid')

    keys: list[str] | None = None
    fields: list[str] | None = None
    where: list[WhereClause] | None = None


def _error(status_code, detail):
    return fastapi.HTTPException(status_code=status_code, detail=detail, headers=NO_STORE)


def _payload_response(payload):
    code = REFUSAL_CODES[payload['refusal']] if payload['status'] == 'refused' else STATUS_CODES[payload['status']]
    headers = dict(NO_STORE)

    if payload['status'] == 'busy':
        headers['Retry-After'] = str(RETRY_AFTER_SECONDS)

    return fastapi.responses.ORJSONResponse(payload, status_code=code, headers=headers)


def _serve(req, ask):
    """
    The response to `ask(service, ctx)`, for a portal that offers exports.
    """
    ctx = get_portal_ctx(req)
    service = getattr(req.app.state, 'export_service', None)

    if service is None or not ctx.config.exports_enabled:
        raise _error(404, NOT_ENABLED)

    try:
        payload = ask(service, ctx)
    except ToolInputError as e:
        raise _error(400, str(e)) from e

    return _payload_response(payload)


@router.post('/export/{index}', response_class=fastapi.responses.ORJSONResponse)
def api_export(index: str, req: fastapi.Request, body: ExportRequest | None = None):
    """
    Write every record a query for these keys would match, unshaped and
    unlimited, to a gzipped JSON-lines file: the whole index when there are no
    keys. The answer is 200 with a url when the export is ready, 202 while it
    is being written (ask again with GET), and 413, 429, 502 or 503 with a
    reason when it cannot be made.
    """
    body = body or ExportRequest()
    where = where_dicts(body.where)

    return _serve(req, lambda service, ctx: service.request(ctx, index, body.keys, body.fields, where))


@router.get('/export/{export_id}', response_class=fastapi.responses.ORJSONResponse)
def api_export_status(export_id: str, req: fastapi.Request):
    """
    How the export with this id is doing: the same answer as the request that
    started it. An id nothing is known of is a 404.
    """
    return _serve(req, lambda service, ctx: service.status(ctx, export_id))
