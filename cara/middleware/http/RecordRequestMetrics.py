"""Request Metrics Middleware — records duration and logs slow requests."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable

from cara.facades import Log
from cara.http import Request, Response
from cara.middleware.http.PathRedaction import PathRedaction
from cara.middleware.Middleware import Middleware


class RecordRequestMetrics(Middleware):
    """Middleware to collect and log request performance metrics."""

    SLOW_REQUEST_THRESHOLD_MS = 500

    async def handle(
        self, request: Request, get_response: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        if request.path and request.path.startswith("/health"):
            return await get_response(request)

        start_time = time.time()
        request.start_time = start_time

        # Measured in ``finally``: every 4xx/5xx leaves the pipeline as a
        # raised exception, and the slowest requests of an incident (a
        # statement timeout, a slow refusal) are exactly those.
        try:
            return await get_response(request)
        finally:
            elapsed_ms = int((time.time() - start_time) * 1000)
            if elapsed_ms > self.SLOW_REQUEST_THRESHOLD_MS:
                path = PathRedaction.loggable_path(request.path, self.application)
                Log.warning(
                    f"Slow request: {request.method} {path} took {elapsed_ms}ms",
                    category="app.http.requests",
                )
