import fastapi
import orjson


class ORJSONResponse(fastapi.responses.JSONResponse):
    """
    JSON rendered by orjson, exactly as FastAPI's own ORJSONResponse renders
    it. FastAPI deprecated that class and warns each time one is made, which
    in production meant a log line on nearly every response.
    """

    def render(self, content) -> bytes:
        return orjson.dumps(content, option=orjson.OPT_NON_STR_KEYS | orjson.OPT_SERIALIZE_NUMPY)
