import json
import logging
from collections.abc import Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from logging.config import dictConfig
from pathlib import Path
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_ID_HEADER = "X-Request-ID"
KAFKA_TRACE_HEADER = "trace_id"
trace_id: ContextVar[str | None] = ContextVar("trace_id", default=None)
logger = logging.getLogger(__name__)


def valid_trace_id(value: str) -> bool:
    return 0 < len(value) <= 128 and value.isascii() and value.isprintable()


@contextmanager
def bind_trace(value: str | None):
    token = trace_id.set(value)
    try:
        yield
    finally:
        trace_id.reset(token)


def kafka_trace(headers: Sequence[tuple[str, bytes | None]]) -> str | None:
    for key, raw in headers:
        if key == KAFKA_TRACE_HEADER and raw is not None:
            value = raw.decode("ascii", errors="replace")
            return value if valid_trace_id(value) else None
    return None


def kafka_trace_headers() -> dict[str, list[tuple[str, bytes]]]:
    value = trace_id.get()
    return {"headers": [(KAFKA_TRACE_HEADER, value.encode("ascii"))]} if value else {}


class RequestTraceMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        supplied_id = Headers(scope=scope).get(REQUEST_ID_HEADER, "").strip()
        request_id = supplied_id if valid_trace_id(supplied_id) else uuid4().hex

        async def send_with_trace(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = request_id
            await send(message)

        with bind_trace(request_id):
            try:
                await self.app(scope, receive, send_with_trace)
            except Exception:
                logger.exception("Необработанная ошибка HTTP-запроса")
                raise


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "trace_id": trace_id.get(),
        }
        for field in ("event", "task_id", "event_id"):
            if hasattr(record, field):
                entry[field] = getattr(record, field)
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)


def configure_json_logging() -> None:
    with Path(__file__).with_name("logging.json").open(encoding="utf-8") as config:
        dictConfig(json.load(config))
