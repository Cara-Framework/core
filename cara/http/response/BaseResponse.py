"""
Base HTTP Response Module.

Core response functionality with ASGI support and basic properties.
Laravel-inspired design with clean separation of concerns.
"""

from __future__ import annotations

import contextlib
import json
import logging
from typing import Any

from cara.configuration import config
from cara.exceptions import InvalidConfigurationSetupException
from cara.http.request import HeaderBag
from cara.support import HTTP_STATUS_CODES


class BaseResponse:
    """
    Base HTTP Response class with core functionality.

    Handles basic response properties, ASGI interface, and fundamental operations.
    Extended by specialized response classes for specific content types.
    """

    def __init__(self, application: Any):
        """
        Initialize a new BaseResponse instance.

        Args:
            application: The application container instance
        """
        self.application = application
        self.content = b""
        self._status = 200
        self.statuses: dict = HTTP_STATUS_CODES
        self.header_bag = HeaderBag()
        self._sent = False
        # True the moment ``http.response.start`` is on the wire. From then
        # on the status line cannot change and a SECOND start is an ASGI
        # protocol violation (uvicorn: "Expected 'http.response.body', but
        # got 'http.response.start'") — every error path below checks this
        # before daring another start.
        self._started = False

    def clone_from(self, other: BaseResponse) -> None:
        """Clone all attributes from another BaseResponse object."""
        self.application = other.application
        self.content = other.content
        self._status = other._status
        self.statuses = other.statuses.copy()
        self.header_bag = other.header_bag.copy()
        self._sent = other._sent
        self._started = other._started

    def is_sent(self) -> bool:
        """Check if response has been sent."""
        return self._sent

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        """Handle ASGI response."""
        if self._sent:
            return

        try:
            self.prepare_content()
            await self._send_response(scope, receive, send)
            self._sent = True
        except Exception as e:
            await self._handle_error(e, send)

    def prepare_content(self) -> None:
        """Prepare response content, ensuring it's in bytes."""
        if not isinstance(self.content, bytes):
            self.content = str(self.content).encode("utf-8")

    async def _send_response(self, scope: dict, receive: Any, send: Any) -> None:
        """Send the response through ASGI interface."""
        headers = self.get_headers()
        await send(
            {
                "type": "http.response.start",
                "status": self._status,
                "headers": headers,
            }
        )
        # The start is on the wire: record it on the object AND the scope,
        # so both this response's error path and the framework exception
        # handler (which builds a FRESH response object) know a second
        # ``http.response.start`` is no longer legal on this connection.
        self._started = True
        scope["response_started"] = True
        await send(
            {
                "type": "http.response.body",
                "body": self.content,
                "more_body": False,
            }
        )

    async def _handle_error(self, error: Exception, send: Any) -> None:
        """Handle response errors gracefully.

        IMPORTANT: this is the LAST-RESORT error path — reached when
        prepare_content / send raises (e.g. JSON-encoding a Decimal that
        the encoder doesn't know how to serialise). It must redact in
        production: ``str(error)`` can leak DB query fragments, file
        paths, internal class names. The framework's
        ``DefaultExceptionHandler`` already applies this redaction for
        normal exceptions; this branch had been omitted.

        The original error is logged here, once, with its traceback: the
        send runs after the pipeline and its error logging, so this is the
        only place that sees it. Without this line the client got a 500
        (or a cut body) and nothing named the cause.
        """
        logging.getLogger("cara.http.response").error(
            "Sending the response failed (%s: %s)",
            type(error).__name__,
            error,
            exc_info=error,
        )
        if self._sent:
            return

        if self._started:
            # Headers already went out — the status cannot change, and a
            # second start would cascade into uvicorn protocol errors on a
            # connection that is already lost. Close the body instead and
            # let the logged exception carry the diagnosis.
            with contextlib.suppress(Exception):
                await send(
                    {
                        "type": "http.response.body",
                        "body": b"",
                        "more_body": False,
                    }
                )
            self._sent = True
            return

        try:
            try:
                debug_value = config("app.debug", False)
            except InvalidConfigurationSetupException:
                debug = False
            else:
                # Last-resort response generation must never disclose an
                # internal exception because a malformed value is truthy.
                debug = debug_value is True

            error_payload = {
                "success": False,
                "message": "Internal Server Error",
                "error": str(error) if debug else "An unexpected error occurred",
            }
            error_content = json.dumps(error_payload).encode("utf-8")
            headers = [
                (b"content-type", b"application/json; charset=utf-8"),
                (b"content-length", str(len(error_content)).encode()),
            ]
            await send(
                {
                    "type": "http.response.start",
                    "status": 500,
                    "headers": headers,
                }
            )
            self._started = True
            await send(
                {
                    "type": "http.response.body",
                    "body": error_content,
                    "more_body": False,
                }
            )
            self._sent = True
        except Exception:
            # Last resort fallback. If OUR error start above already went
            # out, only the body may follow — never a second start.
            try:
                if not self._started:
                    fallback_body = b"Internal Server Error"
                    await send(
                        {
                            "type": "http.response.start",
                            "status": 500,
                            "headers": [
                                (b"content-type", b"text/plain; charset=utf-8"),
                                (b"content-length", str(len(fallback_body)).encode()),
                            ],
                        }
                    )
                    self._started = True
                else:
                    fallback_body = b""
                await send(
                    {
                        "type": "http.response.body",
                        "body": fallback_body,
                        "more_body": False,
                    }
                )
                self._sent = True
            except Exception as exc:
                # The last resort must not raise: the connection is already
                # dead. It stays broad for that, but it is not silent — the
                # line names why the client got no 500.
                logging.getLogger("cara.http.response").warning(
                    "Could not send the fallback 500 (%s: %s); connection lost",
                    type(exc).__name__,
                    exc,
                )

    # =============================================================================
    # BASIC PROPERTIES AND METHODS
    # =============================================================================

    def status(self, status: str | int) -> BaseResponse:
        """Laravel-style status setter."""
        self._status = int(status)
        return self

    def get_status_code(self) -> int:
        """Get current status code."""
        return self._status

    @property
    def status_code(self) -> int:
        """Current status code, read through the PEP-idiomatic attribute name."""
        return self._status

    def data(self) -> bytes:
        """Get response content as bytes."""
        return self.to_bytes()

    def to_bytes(self) -> bytes:
        """Convert content to bytes."""
        if isinstance(self.content, bytes):
            return self.content
        return str(self.content).encode("utf-8")

    def get_headers(self) -> list[tuple[bytes, bytes]]:
        """Get all headers as list of byte tuples for ASGI."""
        return [(k.encode(), str(v).encode()) for k, v in self.header_bag.all().items()]

    def set_content(self, content: str | bytes) -> BaseResponse:
        """
        Laravel-style content setter method.

        Usage:
            response.set_content("Hello World")  # Set content
            response.set_content(b"Binary data")  # Set binary content

        Args:
            content: Content to set

        Returns:
            BaseResponse: Self for method chaining
        """
        # Set content using content attribute
        if isinstance(content, str):
            self.content = content.encode("utf-8")
        else:
            self.content = content
        return self
