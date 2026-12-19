"""
Body Parsing Mixin for HTTP Request.

This mixin provides functionality for parsing request bodies including JSON, form data,
and multipart file uploads with Laravel-like validation and error handling.
"""

from __future__ import annotations

import base64
import json
import logging
from functools import lru_cache
from typing import Any

from python_multipart import MultipartParser
from python_multipart.multipart import parse_options_header

from cara.exceptions import (
    BadRequestException,
    PayloadTooLargeException,
    UnsupportedMediaTypeException,
    ValidationException,
)
from cara.http.BodyLimits import BodyLimits

# Import the class directly from its submodule, NOT via the ``cara.http.request``
# package barrel. The barrel's ``__init__`` imports ``.Request`` first, which pulls
# in this very mixin — so at the moment this line runs the package namespace is only
# partially initialised and ``UploadedFile`` (bound on a later ``__init__`` line) is
# not yet an attribute. ``from cara.http.request import UploadedFile`` then falls back
# to binding the SUBMODULE, and ``UploadedFile(...)`` below raises "'module' object is
# not callable" — aborting every multipart parse. The direct submodule import is
# immune to that load order.
from cara.http.request.UploadedFile import UploadedFile
from cara.http.request.utils.QueryStringParser import QueryStringParser


# ---------------------------------------------------------------------
# Configurable size limits — read once per process so a hot-path call
# doesn't re-walk the config tree on every request.
# ---------------------------------------------------------------------
@lru_cache(maxsize=1)
def _body_limits() -> dict[str, int]:
    """Resolve body-parsing limits from the application config.

    Cached for the life of the process — the values come from boot
    config, so refreshing after a config reload requires
    ``_body_limits.cache_clear()``.
    """
    limits = BodyLimits.configured()
    return {
        "MAX_BODY_SIZE": limits.body_bytes,
        "MAX_FILE_SIZE": limits.file_bytes,
        "MAX_FILES": limits.files,
    }


class MakesBodyParsing:
    """
    Mixin providing body parsing functionality for HTTP requests.

    Handles JSON, form data, and file uploads with proper error handling, validation,
    and caching following Laravel patterns.
    """

    @classmethod
    def _max_body_size(cls) -> int:
        """Resolved process-wide body-size ceiling."""
        return _body_limits()["MAX_BODY_SIZE"]

    @classmethod
    def _max_file_size(cls) -> int:
        return _body_limits()["MAX_FILE_SIZE"]

    @classmethod
    def _max_files(cls) -> int:
        return _body_limits()["MAX_FILES"]

    @classmethod
    def _body_size_limit(cls, max_bytes: int | None) -> int:
        configured = cls._max_body_size()
        if max_bytes is None:
            return configured
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int):
            raise TypeError("max_bytes must be an integer or None")
        if max_bytes < 0:
            raise ValueError("max_bytes must be non-negative")
        return min(configured, max_bytes)

    @staticmethod
    def _payload_too_large(
        max_bytes: int, content_length: int
    ) -> PayloadTooLargeException:
        return PayloadTooLargeException(
            f"Request body too large. Maximum size: {max_bytes} bytes",
            max_bytes=max_bytes,
            content_length=content_length,
        )

    async def body(self, max_bytes: int | None = None) -> bytes:
        """Public accessor for the raw request body bytes.

        Thin wrapper around ``_read_body`` so callers (HMAC verification,
        webhook handlers, etc.) can read the literal bytes without
        reaching for a name-mangled private method. ``max_bytes`` can tighten
        the global body limit for one endpoint. Cached bytes are checked
        against that per-call limit too.
        """
        return await self._read_body(max_bytes=max_bytes)

    async def _read_body(self, max_bytes: int | None = None) -> bytes:
        """
        Read and cache the raw request body from ASGI receive.

        Raises PayloadTooLargeException when the effective body cap is exceeded.
        Raises BadRequestException if the body has already been consumed or fails.
        """
        max_body = self._body_size_limit(max_bytes)
        if self._body is not None:
            if len(self._body) > max_body:
                raise self._payload_too_large(max_body, len(self._body))
            return self._body

        if self._body_consumed:
            raise BadRequestException("Request body stream already consumed")

        # Build the body in a list and join once at the end. The previous
        # ``body += chunk`` loop was O(n²) — each ``+=`` on bytes copies
        # the whole accumulated buffer, so a 10 MB upload arriving in
        # 4 KB chunks did ~31 GB of memcpy. With the list+join approach,
        # total work is O(n).
        chunks: list[bytes] = []
        total_size = 0

        try:
            more = True
            while more:
                message = await self.receive()
                if message.get("type") != "http.request":
                    # ``http.disconnect`` before ``more_body`` went false: the
                    # client left mid-body and the server dropped what it had
                    # buffered. What arrived is a cut body, not a short one —
                    # parsed, ``qty=100`` reads as ``qty=10`` and a multipart
                    # upload loses its last fields without an error.
                    self._body_consumed = True
                    raise BadRequestException(
                        "The connection closed before the request body was complete."
                    )
                chunk = message.get("body", b"")

                # Size check fires BEFORE the chunk is added to the
                # accumulator so we don't allocate the chunk if it
                # would tip us past the cap.
                if chunk:
                    total_size += len(chunk)
                    if total_size > max_body:
                        # Drain without retaining further chunks so the ASGI
                        # server can release the connection cleanly while the
                        # accumulator never grows beyond the cap.
                        while message.get("more_body", False):
                            try:
                                message = await self.receive()
                            except Exception:
                                logging.getLogger("cara.http.body").debug(
                                    "request body drain failed after size cap",
                                    exc_info=True,
                                )
                                break
                            total_size += len(message.get("body", b""))
                        raise self._payload_too_large(max_body, total_size)
                    chunks.append(chunk)

                more = message.get("more_body", False)
        except BadRequestException, PayloadTooLargeException:
            # (A cut body marked itself consumed above: its stream is gone.)
            # Don't mark the body consumed on a size-cap violation —
            # the request is going to 4xx and ``_body`` was never
            # assigned, so a future ``_read_body`` call from a
            # downstream handler would otherwise see "_body_consumed
            # = True && _body is None" and raise a misleading "stream
            # already consumed" error on top of the size error.
            raise
        except Exception as exc:
            # Genuine I/O / receive failure — consider the stream
            # gone. Mark consumed so we don't retry the receive() loop.
            self._body_consumed = True
            raise BadRequestException(f"Failed to read request body: {exc}") from exc

        body = b"".join(chunks)
        self._body = body
        self._body_consumed = True
        return body

    async def json(self) -> dict[str, Any]:
        """
        Parse and cache JSON body.

        Returns empty dict on empty body. Raises BadRequestException on invalid JSON.
        """
        if self._json_data is not None:
            return self._json_data

        raw = await self._read_body()
        if not raw:
            self._json_data = {}
            return self._json_data

        # ValueError, not just JSONDecodeError: a 4300+ digit integer and
        # non-UTF bytes raise plain ValueError / UnicodeDecodeError, and
        # deep nesting (``[`` * 200_000) raises RecursionError — all the
        # client's malformed body, none of them a 500 + Sentry event.
        try:
            self._json_data = json.loads(raw)
            return self._json_data
        except (ValueError, RecursionError) as exc:
            raise BadRequestException(f"Invalid JSON body: {exc}") from exc

    async def _json_input(self) -> Any:
        """The JSON body as handler INPUT (``all``, ``json_dict``, ``json_object``).

        :meth:`json` is the parse alone — what a middleware peeks with, and
        a raw-body door after it must still get its bytes. A request class
        that refuses input before a handler binds it does so here, on every
        input read, never in the parse.
        """
        return await self.json()

    async def json_dict(self) -> dict[str, Any]:
        """Parse JSON body, always returning a dict.

        Replaces the repeated controller pattern::

            body = await request.json()
            if not isinstance(body, dict):
                body = {}

        If the body parses to a non-dict (e.g. a list or scalar),
        returns an empty dict instead of raising.
        """
        data = await self._json_input()
        return data if isinstance(data, dict) else {}

    async def json_object(self) -> dict[str, Any]:
        """Parse the JSON body and REJECT anything that is not an object.

        The strict sibling of :meth:`json_dict`, for endpoints that read the
        body directly instead of going through a ``FormRequest``.
        ``json_dict`` swallows ``[1, 2]`` or ``"text"`` into ``{}``; the
        caller then validates an empty payload and answers "field is
        required", which points the client at the wrong mistake. This one
        names the real one: a non-object body is a 422 whose failing field is
        ``body``.

        An empty body still returns ``{}`` — that is "nothing sent", not "the
        wrong shape". Malformed JSON keeps raising the framework's 400 from
        :meth:`json` rather than being re-wrapped, so one broken body does not
        report two different error types depending on which endpoint received
        it.
        """
        data = await self._json_input()
        if data is None:
            return {}
        if not isinstance(data, dict):
            raise ValidationException.field("body", "Request body must be a JSON object.")
        return data

    def _validate_multipart_structure(self, content_type: str) -> bytes | None:
        """Validate multipart content type and extract boundary.

        The media type is compared case-insensitively, as ``all()`` routes
        it (``Multipart/Form-Data`` is the same type); the boundary is read
        from the header as sent, because its value is case-sensitive.
        """
        if self._media_type(content_type) != "multipart/form-data":
            return None

        try:
            params = parse_options_header(content_type.encode())[1]
            boundary = params.get(b"boundary")
            if not boundary:
                raise BadRequestException("Missing boundary in multipart/form-data")
            return boundary
        except Exception as exc:
            raise BadRequestException(
                f"Invalid multipart content-type header: {exc}"
            ) from exc

    def _validate_uploaded_file(
        self, name: str, filename: str, content: bytes, content_type: str
    ) -> None:
        """Validate uploaded file before creating UploadedFile instance."""
        # Check file size
        max_file = self._max_file_size()
        if len(content) > max_file:
            raise BadRequestException(
                f"File '{filename}' exceeds maximum size of {max_file} bytes"
            )

        # Check if file is empty
        if len(content) == 0:
            raise BadRequestException(f"File '{filename}' is empty")

        # Validate filename
        if not filename or filename.strip() == "":
            raise BadRequestException("Filename cannot be empty")

        # Check for dangerous filenames
        dangerous_names = [".", "..", ""]
        if filename in dangerous_names:
            raise BadRequestException(f"Invalid filename: '{filename}'")

        # A path separator makes the name a path. ``..`` is a traversal only
        # as a whole segment, and with no separator allowed that segment is
        # the whole name (refused above): ``shoe..front.jpg`` is a name.
        if "/" in filename or "\\" in filename:
            raise BadRequestException(
                f"Filename contains invalid characters: '{filename}'"
            )

    async def _parse_multipart(self) -> None:
        """
        Parse multipart/form‐data body into files and form parameters.

        Caches results so subsequent calls do not re‐parse.
        Enhanced with Laravel-like validation and error handling.
        """
        if self._files is not None:
            self._raise_multipart_failure()
            return

        self._files = {}
        self._form_params = {}
        try:
            await self._parse_form_body()
        except Exception as exc:
            # The parse is cached by ``_files`` being set, so a failure has
            # to be cached with it. It was not: the first ``files()`` raised
            # "Too many files uploaded" and the SECOND returned the files
            # parsed before the limit, as if the upload had been accepted —
            # and ``all()`` then forgave the first raise, so a handler reading
            # ``all()`` then ``files()`` never saw the refusal at all. Keep
            # nothing of a refused body and answer every later read the same.
            self._files, self._form_params = {}, {}
            self._multipart_failure = exc
            raise

    def _raise_multipart_failure(self) -> None:
        """Re-raise the failure a previous form parse ended with, if any."""
        failure = getattr(self, "_multipart_failure", None)
        if failure is not None:
            raise failure

    async def _parse_form_body(self) -> None:
        """Parse the form body into ``_files`` / ``_form_params`` (uncached)."""
        content_type = self.header("content-type", "")

        # application/x-www-form-urlencoded is a form body too — routing
        # it into the multipart branch used to bail at boundary
        # validation and silently drop every form field.
        if self._media_type(content_type) == "application/x-www-form-urlencoded":
            raw = await self._read_body()
            if raw:
                self._form_params = QueryStringParser().parse(
                    raw.decode("utf-8", errors="replace")
                )
            return

        # Validate and extract boundary
        boundary = self._validate_multipart_structure(content_type)
        if boundary is None:
            self._form_params = {}
            return

        raw = await self._read_body()
        if not raw:
            return

        try:
            # Storage for current part being processed
            current_part = {}
            file_count = 0

            def on_part_begin():
                nonlocal current_part
                current_part = {
                    "headers": {},
                    "name": None,
                    "filename": None,
                    "content_type": None,
                    # Chunk list, joined once at part end — ``bytes +=``
                    # is O(n²) over a large upload (same fix as _read_body).
                    "data": [],
                }

            def on_header_field(data, start, end):
                current_part["_header_field"] = data[start:end].decode("utf-8").lower()

            def on_header_value(data, start, end):
                field = current_part.get("_header_field", "")
                value = data[start:end].decode("utf-8")
                current_part["headers"][field] = value

                # Parse Content-Disposition header
                if field == "content-disposition":
                    disp_parts = value.split(";")
                    for part in disp_parts[1:]:  # Skip the first part (form-data)
                        if "=" in part:
                            key, val = part.strip().split("=", 1)
                            val = val.strip('"')  # Remove quotes
                            if key.strip() == "name":
                                current_part["name"] = val
                            elif key.strip() == "filename":
                                current_part["filename"] = val
                elif field == "content-type":
                    current_part["content_type"] = value

            def on_part_data(data, start, end):
                current_part["data"].append(data[start:end])

            max_files = self._max_files()

            def on_part_end():
                nonlocal current_part, file_count
                name = current_part.get("name")
                filename = current_part.get("filename")
                content = b"".join(current_part.get("data", []))

                if not name:
                    return  # Skip parts without names

                if filename:
                    # This is a file upload
                    file_count += 1
                    if file_count > max_files:
                        raise BadRequestException(
                            f"Too many files uploaded. Maximum: {max_files}"
                        )

                    # Validate file before creating UploadedFile
                    self._validate_uploaded_file(
                        name,
                        filename,
                        content,
                        current_part.get("content_type", "application/octet-stream"),
                    )

                    # Create UploadedFile instance
                    uploaded_file = UploadedFile(
                        name=name,
                        filename=filename,
                        content_type=current_part.get(
                            "content_type", "application/octet-stream"
                        ),
                        content=content,
                    )

                    # Validate the created file
                    if not uploaded_file.is_valid():
                        raise BadRequestException(f"Invalid file upload: '{filename}'")

                    self._files[name] = uploaded_file
                else:
                    # This is a form field
                    try:
                        self._form_params[name] = content.decode("utf-8")
                    except UnicodeDecodeError:
                        # Fallback to latin-1 for binary data in forms
                        try:
                            self._form_params[name] = content.decode("latin-1")
                        except UnicodeDecodeError:
                            # Last resort: base64 encode. Log this because
                            # downstream code expects a plain string but
                            # gets base64 — can cause silent data corruption
                            # in validation or DB writes.

                            logging.getLogger("cara.http.body").warning(
                                "Form field '%s' could not be decoded as "
                                "utf-8 or latin-1; base64-encoding raw bytes",
                                name,
                            )
                            self._form_params[name] = base64.b64encode(content).decode(
                                "ascii"
                            )

            # Create parser with callbacks
            parser = MultipartParser(
                boundary,
                callbacks={
                    "on_part_begin": on_part_begin,
                    "on_header_field": on_header_field,
                    "on_header_value": on_header_value,
                    "on_part_data": on_part_data,
                    "on_part_end": on_part_end,
                },
            )

            # Write data to parser. Note: ``MultipartParser.write`` runs
            # the registered callbacks synchronously, so a
            # ``BadRequestException`` raised from ``on_part_end`` (e.g.
            # too-many-files, oversize file) propagates straight out of
            # ``parser.write`` — which is what the ``except`` below
            # forwards verbatim. Without the ``isinstance`` guard the
            # specific user-facing message ("Too many files uploaded.
            # Maximum: 20") was being rewrapped as a generic "Failed to
            # parse multipart data: ..." string, hiding the actual cause
            # from the validator.
            parser.write(raw)
            parser.finalize()

        except BadRequestException:
            raise
        except Exception as exc:
            raise BadRequestException(f"Failed to parse multipart data: {exc}") from exc

    async def form(self) -> dict[str, Any]:
        """
        Return form parameters parsed from body.

        If multipart, also populates self._files.
        """
        if self._form_params is None:
            await self._parse_multipart()
        else:
            self._raise_multipart_failure()
        return self._form_params or {}

    async def files(self) -> dict[str, UploadedFile]:
        """
        Return uploaded files; triggers multipart parsing if needed.

        Returns a dict of field_name -> UploadedFile instances.
        """
        if self._files is None:
            await self._parse_multipart()
        else:
            self._raise_multipart_failure()
        return self._files or {}

    async def file(self, name: str) -> UploadedFile | None:
        """
        Get a specific uploaded file by field name.

        Args:
            name: The form field name

        Returns:
            UploadedFile instance or None if not found
        """
        files = await self.files()
        return files.get(name)

    async def has_file(self, name: str) -> bool:
        """
        Check if a file was uploaded for the given field name.

        Args:
            name: The form field name

        Returns:
            True if file exists and is valid
        """
        file = await self.file(name)
        return file is not None and file.is_valid()

    async def validate_file(self, field_name: str, **rules) -> str | None:
        """
        Simple file validation - Laravel style.

        Args:
            field_name: Form field name
            **rules: max_size, required, image

        Returns:
            Error message or None
        """
        file = await self.file(field_name)

        # Required check
        if rules.get("required", False) and not file:
            return f"The {field_name} field is required."

        if not file:
            return None

        # Size check
        if "max_size" in rules and file.size > rules["max_size"]:
            max_mb = rules["max_size"] / (1024 * 1024)
            return f"The {field_name} may not be greater than {max_mb:.1f}MB."

        # Image check
        if rules.get("image", False) and not file.is_image():
            return f"The {field_name} must be an image."

        return None

    async def all(self) -> dict[str, Any]:
        """
        Combine all inputs (query, form, JSON) with priority: JSON > form > query.

        Returns a flat dict with Laravel-like behavior.
        """
        # Query params as parsed. The parser already collapses a repeated
        # plain key to its first value, so a top-level list here came from
        # ``key[]`` / ``key[n]`` notation and stays a list even with one
        # element — flattening it made ``?ids[]=5`` a string that fails an
        # ``array`` rule while ``?ids[]=5&ids[]=6`` passed.
        result: dict[str, Any] = dict(self._input.all_as_values())

        # Check content type to avoid race condition between form() and json()
        content_type = self.header("content-type", "")
        media_type = self._media_type(content_type)

        if media_type in ("multipart/form-data", "application/x-www-form-urlencoded"):
            # Handle as form data. A refused body (bad boundary, too many
            # files, an oversized upload) fails here exactly as it fails
            # ``files()``: forgiving it ran a handler that only reads
            # ``all()`` on the query alone, and it answered 200 for an upload
            # it had silently dropped. ``form()`` re-raises the cached failure
            # on every later read too, so no reader sees a partial body.
            form_data = await self.form()
            if form_data:
                result.update(form_data)
        elif self._is_json_media_type(content_type):
            # Handle as JSON data. The previous version swallowed
            # invalid-JSON errors silently which made
            # ``Validation.make(request.input(), {...})`` look like
            # every field was missing — a 422 with a list of
            # "field required" messages — instead of telling the
            # caller their JSON was malformed. The explicit
            # ``Content-Type: application/json`` is a strong enough
            # signal that the client INTENDED to send JSON, so a
            # parse error is worth surfacing as a 400.
            json_data = await self._json_input()
            if isinstance(json_data, dict):
                result.update(json_data)
        else:
            # A body without a declared, supported representation is not
            # speculative JSON. Accepting text/plain JSON made the wire
            # contract depend on parser luck and let proxy/client mistakes
            # perform real mutations. Empty-body GET/query requests remain
            # valid; 415 applies only when there is an actual representation.
            raw = await self._read_body()
            if raw:
                raise UnsupportedMediaTypeException(
                    "Request body must use application/json, a +json media type, "
                    "application/x-www-form-urlencoded, or multipart/form-data.",
                    received_media_type=media_type or "missing",
                )

        return result

    @staticmethod
    def _media_type(content_type: str) -> str:
        """The media type of a Content-Type, without parameters, lower-cased.

        The one reader every body branch uses: media types are
        case-insensitive, so ``all()`` and the form parser must agree on
        ``Multipart/Form-Data`` — when they did not, ``all()`` routed it to
        the form parser and the parser read it as no form at all.
        """
        return content_type.split(";", 1)[0].strip().lower()

    @classmethod
    def _is_json_media_type(cls, content_type: str) -> bool:
        media_type = cls._media_type(content_type)
        return media_type == "application/json" or media_type.endswith("+json")
