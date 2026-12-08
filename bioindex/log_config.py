import json
import logging
import time

# Fields the access middleware attaches to its records. It sets every one of
# them on every request, so a null here means "nothing applied" - no portal
# resolved, no route matched - and not "not recorded". Of the rest of what the
# app logs, only the MCP tool lines carry any of them (portal, latency_ms).
ACCESS_FIELDS = (
    'portal',
    'request_id',
    'method',
    'route',
    'path',
    'query',
    'status',
    'response_bytes',
    'latency_ms',
    'worker_pid',
    'client_ip',
    'user_agent',
)

# Fields of the one line bioindex.mcp writes per tool call, alongside the
# portal and latency_ms above. A field a call has nothing for is left out.
TOOL_FIELDS = (
    'tool',
    'index',
    'keys',
    'outcome',
    'rows',
    'bytes_scanned',
    'result_bytes',
    'export_id',
    # what became of an export; not `status`, which is the http status above
    'result_status',
)


class JsonFormatter(logging.Formatter):
    """
    One JSON object per line, which is what CloudWatch wants to see.
    """

    # log in UTC whatever the host is set to, and say so, rather than
    # emitting a bare local timestamp nothing can interpret later
    converter = time.gmtime

    def format(self, record):
        payload = {
            'time': self.formatTime(record, '%Y-%m-%dT%H:%M:%SZ'),
            'level': record.levelname,
            'logger': record.name,
            'msg': record.getMessage(),
        }

        for field in ACCESS_FIELDS + TOOL_FIELDS:
            if hasattr(record, field):
                payload[field] = getattr(record, field)

        if record.exc_info:
            payload['exc'] = self.formatException(record.exc_info)

        return json.dumps(payload)


# uvicorn's own access log is off (the middleware emits the canonical one),
# and existing loggers stay enabled so bioindex.access survives dictConfig.
# Likewise the MCP SDK's: it logs a line at INFO for every stateless request,
# and bioindex.mcp, a separate tree, already writes the one line per tool call.
# Its warnings and errors still reach the root handler.
LOGGING_CONFIG = {
    'version': 1,
    'disable_existing_loggers': False,
    'formatters': {
        'json': {'()': 'bioindex.log_config.JsonFormatter'},
    },
    'handlers': {
        'stdout': {
            'class': 'logging.StreamHandler',
            'stream': 'ext://sys.stdout',
            'formatter': 'json',
        },
    },
    'root': {'level': 'INFO', 'handlers': ['stdout']},
    'loggers': {
        'uvicorn': {'level': 'INFO', 'handlers': ['stdout'], 'propagate': False},
        'uvicorn.error': {'level': 'INFO', 'handlers': ['stdout'], 'propagate': False},
        'uvicorn.access': {'level': 'WARNING', 'handlers': ['stdout'], 'propagate': False},
        'mcp': {'level': 'WARNING'},
    },
}
