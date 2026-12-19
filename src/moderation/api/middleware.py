from time import perf_counter

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from moderation.metrics import HTTP_DURATION, HTTP_IN_FLIGHT, HTTP_REQUESTS

EXCLUDED_PATHS = frozenset({"/metrics", "/health/live", "/health/ready"})


class MetricsMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in EXCLUDED_PATHS:
            await self.app(scope, receive, send)
            return

        status = 500

        async def send_with_status(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        HTTP_IN_FLIGHT.inc()
        started = perf_counter()
        try:
            await self.app(scope, receive, send_with_status)
        finally:
            route = scope.get("route")
            path = getattr(route, "path", None) or "unmatched"
            method = scope["method"]
            HTTP_REQUESTS.labels(method, path, str(status)).inc()
            HTTP_DURATION.labels(method, path).observe(perf_counter() - started)
            HTTP_IN_FLIGHT.dec()
