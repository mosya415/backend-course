import json
import logging
import re
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from uuid import uuid4

trace_id: ContextVar[str | None] = ContextVar("trace_id", default=None)
VALID_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")


def validated_id(value: str | None) -> str | None:
    return value if value and VALID_ID.fullmatch(value) else None


@contextmanager
def traced(value: str | None):
    token = trace_id.set(value)
    try:
        yield
    finally:
        trace_id.reset(token)


class JsonLogFormatter(logging.Formatter):
    def format(self, record):
        fields = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "trace_id": trace_id.get(),
        }
        if record.exc_info:
            fields["exception"] = self.formatException(record.exc_info)
        return json.dumps(fields, ensure_ascii=False)


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    for name in ("uvicorn", "uvicorn.access", "uvicorn.error"):
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = True


class TraceMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = dict(scope["headers"])
        incoming = headers.get(b"x-request-id", b"").decode("ascii", errors="replace")
        current = validated_id(incoming) or uuid4().hex

        async def respond(message):
            if message["type"] == "http.response.start":
                message["headers"] = [*message.get("headers", ()), (b"x-request-id", current.encode("ascii"))]
            await send(message)

        with traced(current):
            await self.app(scope, receive, respond)
