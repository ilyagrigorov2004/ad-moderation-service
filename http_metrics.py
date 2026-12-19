from collections.abc import Callable
from time import perf_counter

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from metrics import HTTP_DURATION, HTTP_IN_FLIGHT, HTTP_REQUESTS

EXCLUDED_PATHS = {"/metrics", "/health/live", "/health/ready"}
HTTP_METHODS = {"GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH"}


class HTTPMetricsMiddleware:
    def __init__(self, app: ASGIApp, route_paths: dict[Callable, str]):
        self.app = app
        self.route_paths = route_paths

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"].rstrip("/") in EXCLUDED_PATHS:
            await self.app(scope, receive, send)
            return

        start = perf_counter()
        HTTP_IN_FLIGHT.inc()
        method = scope["method"] if scope["method"] in HTTP_METHODS else "OTHER"
        status = 500
        recorded = False

        def record() -> None:
            nonlocal recorded
            recorded = True
            route = scope.get("route")
            # Встроенные маршруты Swagger и OpenAPI оставляют только endpoint.
            if route is not None:
                path = route.path
            else:
                path = self.route_paths.get(scope.get("endpoint"), "unmatched")
            HTTP_IN_FLIGHT.dec()
            HTTP_REQUESTS.labels(method, path, status).inc()
            HTTP_DURATION.labels(method, path).observe(perf_counter() - start)

        async def send_with_metrics(message: Message) -> None:
            nonlocal status
            await send(message)
            if message["type"] == "http.response.start":
                status = message["status"]
            if message["type"] == "http.response.body" and not message.get("more_body"):
                record()

        try:
            await self.app(scope, receive, send_with_metrics)
        except Exception:
            status = 500
            raise
        finally:
            if not recorded:
                record()
