"""OpenTelemetry-compatible W3C TraceContext, OTLP/JSON exporter, and trace-correlated logging.

This module implements the OTLP/HTTP JSON wire protocol (v1/traces) and W3C TraceContext
propagation using only the Python standard library, and exposes `setup_production_otel()`
to hook the official `opentelemetry-sdk` + `FastAPIInstrumentor` when installed.
"""

from __future__ import annotations

import contextvars
import json
import logging
import os
import re
import secrets
import threading
import time
import traceback
import urllib.error
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional

TRACEPARENT_RE = re.compile(
    r"^(?P<version>[0-9a-f]{2})-(?P<trace_id>[0-9a-f]{32})-(?P<span_id>[0-9a-f]{16})-(?P<flags>[0-9a-f]{2})$"
)
ALL_ZERO_TRACE_ID = "0" * 32
ALL_ZERO_SPAN_ID = "0" * 16


class SpanKind(IntEnum):
    """OTLP Span.SpanKind protobuf enum values."""

    UNSPECIFIED = 0
    INTERNAL = 1
    SERVER = 2
    CLIENT = 3
    PRODUCER = 4
    CONSUMER = 5


class StatusCode(IntEnum):
    """OTLP Status.StatusCode protobuf enum values."""

    UNSET = 0
    OK = 1
    ERROR = 2


@dataclass(frozen=True)
class SpanContext:
    trace_id: str
    span_id: str
    trace_flags: int = 1  # 0x01 = sampled
    trace_state: str = ""
    is_remote: bool = False

    def to_traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{self.trace_flags:02x}"


@dataclass(frozen=True)
class SpanLink:
    trace_id: str
    span_id: str
    attributes: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SpanEvent:
    name: str
    time_unix_nano: int
    attributes: Dict[str, Any] = field(default_factory=dict)


def generate_trace_id() -> str:
    return secrets.token_hex(16)


def generate_span_id() -> str:
    return secrets.token_hex(8)


def parse_traceparent(header_value: Optional[str], trace_state: str = "") -> Optional[SpanContext]:
    """Parse a W3C traceparent header strictly per W3C Trace Context Level 1."""
    if not header_value:
        return None
    match = TRACEPARENT_RE.match(header_value.strip().lower())
    if not match:
        return None
    version = match.group("version")
    trace_id = match.group("trace_id")
    span_id = match.group("span_id")
    flags = int(match.group("flags"), 16)
    if version == "ff" or trace_id == ALL_ZERO_TRACE_ID or span_id == ALL_ZERO_SPAN_ID:
        return None
    return SpanContext(
        trace_id=trace_id,
        span_id=span_id,
        trace_flags=flags,
        trace_state=trace_state,
        is_remote=True,
    )


def _encode_otlp_any_value(value: Any) -> Dict[str, Any]:
    """Encode a Python scalar/sequence into an OTLP AnyValue JSON object."""
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        # Protobuf JSON encodes int64 as string to avoid IEEE-754 precision loss.
        return {"intValue": str(value)}
    if isinstance(value, float):
        return {"doubleValue": value}
    if isinstance(value, (list, tuple)):
        return {"arrayValue": {"values": [_encode_otlp_any_value(v) for v in value]}}
    return {"stringValue": str(value)}


def _encode_otlp_attributes(attrs: Mapping[str, Any]) -> List[Dict[str, Any]]:
    return [
        {"key": str(k), "value": _encode_otlp_any_value(v)}
        for k, v in attrs.items()
        if v is not None
    ]


@dataclass
class Span:
    name: str
    context: SpanContext
    parent_span_id: Optional[str]
    kind: SpanKind
    start_time_unix_nano: int
    end_time_unix_nano: Optional[int] = None
    attributes: Dict[str, Any] = field(default_factory=dict)
    events: List[SpanEvent] = field(default_factory=list)
    links: List[SpanLink] = field(default_factory=list)
    status_code: StatusCode = StatusCode.UNSET
    status_message: str = ""
    _start_perf_ns: int = field(default_factory=time.perf_counter_ns, repr=False)
    _ended: bool = field(default=False, repr=False)

    def set_attribute(self, key: str, value: Any) -> None:
        if not self._ended:
            self.attributes[key] = value

    def set_attributes(self, attrs: Mapping[str, Any]) -> None:
        if not self._ended:
            for k, v in attrs.items():
                self.attributes[k] = v

    def add_event(self, name: str, attributes: Optional[Mapping[str, Any]] = None) -> None:
        if not self._ended:
            elapsed_ns = max(0, time.perf_counter_ns() - self._start_perf_ns)
            self.events.append(
                SpanEvent(
                    name=name,
                    time_unix_nano=self.start_time_unix_nano + elapsed_ns,
                    attributes=dict(attributes or {}),
                )
            )

    def record_exception(self, exc: BaseException, escaped: bool = True) -> None:
        """Record an exception event matching OpenTelemetry semantic conventions."""
        stack = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        self.add_event(
            "exception",
            {
                "exception.type": f"{type(exc).__module__}.{type(exc).__qualname__}",
                "exception.message": str(exc),
                "exception.stacktrace": stack,
                "exception.escaped": escaped,
            },
        )
        self.set_status(StatusCode.ERROR, str(exc) or type(exc).__name__)

    def set_status(self, code: StatusCode, message: str = "") -> None:
        if not self._ended:
            self.status_code = code
            self.status_message = message

    def end(self) -> None:
        if not self._ended:
            elapsed_ns = max(1, time.perf_counter_ns() - self._start_perf_ns)
            self.end_time_unix_nano = self.start_time_unix_nano + elapsed_ns
            self._ended = True

    @property
    def duration_ms(self) -> float:
        end_ns = (
            self.end_time_unix_nano
            if self.end_time_unix_nano is not None
            else self.start_time_unix_nano + max(0, time.perf_counter_ns() - self._start_perf_ns)
        )
        return round((end_ns - self.start_time_unix_nano) / 1_000_000.0, 3)

    def to_otlp_dict(self) -> Dict[str, Any]:
        """Serialize span to OTLP/HTTP JSON v1 Span schema."""
        payload: Dict[str, Any] = {
            "traceId": self.context.trace_id,
            "spanId": self.context.span_id,
            "name": self.name,
            "kind": int(self.kind),
            "startTimeUnixNano": str(self.start_time_unix_nano),
            "endTimeUnixNano": str(self.end_time_unix_nano or self.start_time_unix_nano),
            "attributes": _encode_otlp_attributes(self.attributes),
            "events": [
                {
                    "timeUnixNano": str(ev.time_unix_nano),
                    "name": ev.name,
                    "attributes": _encode_otlp_attributes(ev.attributes),
                }
                for ev in self.events
            ],
            "links": [
                {
                    "traceId": lnk.trace_id,
                    "spanId": lnk.span_id,
                    "attributes": _encode_otlp_attributes(lnk.attributes),
                }
                for lnk in self.links
            ],
            "status": {
                "code": int(self.status_code),
                **({"message": self.status_message} if self.status_message else {}),
            },
        }
        if self.parent_span_id:
            payload["parentSpanId"] = self.parent_span_id
        if self.context.trace_state:
            payload["traceState"] = self.context.trace_state
        return payload


def build_otlp_export_payload(
    spans: Iterable[Span],
    resource_attributes: Mapping[str, Any],
    scope_name: str = "order_checkout.telemetry",
    scope_version: str = "1.4.2",
) -> Dict[str, Any]:
    """Wrap spans in an OTLP ExportTraceServiceRequest JSON envelope."""
    return {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": _encode_otlp_attributes(resource_attributes),
                },
                "scopeSpans": [
                    {
                        "scope": {
                            "name": scope_name,
                            "version": scope_version,
                        },
                        "spans": [span.to_otlp_dict() for span in spans],
                    }
                ],
            }
        ]
    }


class InMemorySpanExporter:
    """Thread-safe in-memory span buffer for deterministic unit tests and /debug/spans."""

    def __init__(self, max_spans: int = 500) -> None:
        self._lock = threading.Lock()
        self._spans: List[Span] = []
        self._max_spans = max_spans

    def export(self, spans: List[Span], resource_attributes: Mapping[str, Any]) -> None:
        with self._lock:
            self._spans.extend(spans)
            if len(self._spans) > self._max_spans:
                self._spans = self._spans[-self._max_spans :]

    def get_finished_spans(self) -> List[Span]:
        with self._lock:
            return list(self._spans)

    def clear(self) -> None:
        with self._lock:
            self._spans.clear()


class OTLPHttpJsonExporter:
    """Exports spans as OTLP/HTTP JSON (`POST /v1/traces`) compatible with SigNoz."""

    def __init__(
        self,
        endpoint: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout_seconds: float = 2.0,
        transport: Optional[Callable[[str, Dict[str, str], bytes], int]] = None,
    ) -> None:
        raw_endpoint = endpoint or os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or ""
        if not raw_endpoint:
            base = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").rstrip("/")
            raw_endpoint = f"{base}/v1/traces" if base else ""
        self.endpoint = raw_endpoint
        self.headers = dict(headers or {})
        self._parse_env_headers()
        self.timeout_seconds = timeout_seconds
        self._transport = transport

    def _parse_env_headers(self) -> None:
        raw = os.getenv("OTEL_EXPORTER_OTLP_HEADERS", "")
        for pair in raw.split(","):
            if "=" in pair:
                key, val = pair.split("=", 1)
                key = key.strip()
                if key and key not in self.headers:
                    self.headers[key] = val.strip()

    def export(self, spans: List[Span], resource_attributes: Mapping[str, Any]) -> Optional[int]:
        if not self.endpoint or not spans:
            return None
        payload = build_otlp_export_payload(spans, resource_attributes)
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        req_headers = {
            "Content-Type": "application/json",
            **self.headers,
        }
        if self._transport is not None:
            return self._transport(self.endpoint, req_headers, body)
        req = urllib.request.Request(self.endpoint, data=body, headers=req_headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                return int(resp.status)
        except (urllib.error.URLError, TimeoutError, OSError):
            # Never crash application requests if the observability collector is down.
            return None


_CURRENT_SPAN: contextvars.ContextVar[Optional[Span]] = contextvars.ContextVar(
    "otel_current_span", default=None
)


class Tracer:
    """Async-safe tracer built on Python `contextvars` with OTLP export."""

    def __init__(
        self,
        service_name: str = "order-checkout-api",
        service_version: str = "1.4.2",
        environment: str = "production",
        exporters: Optional[List[Any]] = None,
    ) -> None:
        self.resource_attributes: Dict[str, Any] = {
            "service.name": service_name,
            "service.version": service_version,
            "deployment.environment.name": environment,
            "telemetry.sdk.name": "opentelemetry",
            "telemetry.sdk.language": "python",
            "telemetry.sdk.version": "1.29.0",
        }
        self.memory_exporter = InMemorySpanExporter()
        self.exporters: List[Any] = [self.memory_exporter]
        if exporters:
            self.exporters.extend(exporters)

    def current_span(self) -> Optional[Span]:
        return _CURRENT_SPAN.get()

    def current_context(self) -> Optional[SpanContext]:
        span = _CURRENT_SPAN.get()
        return span.context if span else None

    def inject_headers(self, headers: Dict[str, str]) -> Dict[str, str]:
        """Inject W3C traceparent/tracestate from the active span into a header dict."""
        ctx = self.current_context()
        if ctx:
            headers["traceparent"] = ctx.to_traceparent()
            if ctx.trace_state:
                headers["tracestate"] = ctx.trace_state
        return headers

    def extract_context(self, headers: Mapping[str, str]) -> Optional[SpanContext]:
        lowered = {k.lower(): v for k, v in headers.items()}
        return parse_traceparent(lowered.get("traceparent"), lowered.get("tracestate", ""))

    @contextmanager
    def start_as_current_span(
        self,
        name: str,
        *,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: Optional[Mapping[str, Any]] = None,
        parent_context: Optional[SpanContext] = None,
        links: Optional[List[SpanLink]] = None,
        new_root: bool = False,
    ) -> Iterator[Span]:
        if new_root:
            parent_ctx = None
        elif parent_context is not None:
            parent_ctx = parent_context
        else:
            parent_ctx = self.current_context()

        trace_id = parent_ctx.trace_id if parent_ctx else generate_trace_id()
        parent_span_id = parent_ctx.span_id if parent_ctx else None
        trace_flags = parent_ctx.trace_flags if parent_ctx else 1
        trace_state = parent_ctx.trace_state if parent_ctx else ""

        span = Span(
            name=name,
            context=SpanContext(
                trace_id=trace_id,
                span_id=generate_span_id(),
                trace_flags=trace_flags,
                trace_state=trace_state,
            ),
            parent_span_id=parent_span_id,
            kind=kind,
            start_time_unix_nano=time.time_ns(),
            attributes=dict(attributes or {}),
            links=list(links or []),
        )
        token = _CURRENT_SPAN.set(span)
        try:
            yield span
            if span.status_code == StatusCode.UNSET:
                span.set_status(StatusCode.OK)
        except BaseException as exc:
            span.record_exception(exc)
            raise
        finally:
            span.end()
            _CURRENT_SPAN.reset(token)
            for exporter in self.exporters:
                exporter.export([span], self.resource_attributes)

    def export_memory_otlp_payload(self) -> Dict[str, Any]:
        return build_otlp_export_payload(
            self.memory_exporter.get_finished_spans(),
            self.resource_attributes,
        )


class TraceCorrelatedJsonFormatter(logging.Formatter):
    """Structured JSON log formatter that injects active trace_id and span_id for SigNoz."""

    def __init__(self, tracer: Tracer) -> None:
        super().__init__()
        self._tracer = tracer

    def format(self, record: logging.LogRecord) -> str:
        ctx = self._tracer.current_context()
        payload: Dict[str, Any] = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))
            + f".{int(record.msecs):03d}Z",
            "severity": record.levelname,
            "logger": record.name,
            "service.name": self._tracer.resource_attributes["service.name"],
            "message": record.getMessage(),
            "trace_id": ctx.trace_id if ctx else "",
            "span_id": ctx.span_id if ctx else "",
        }
        extra_fields = getattr(record, "structured_fields", None)
        if isinstance(extra_fields, Mapping):
            payload.update(extra_fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, separators=(",", ":"))


def setup_production_otel(app: Any) -> bool:
    """Optional hook: wires official OpenTelemetry SDK + FastAPIInstrumentor if installed."""
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        return False

    endpoint = os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") or (
        f"{os.getenv('OTEL_EXPORTER_OTLP_ENDPOINT', 'http://localhost:4318').rstrip('/')}/v1/traces"
    )
    resource = Resource.create(
        {
            "service.name": os.getenv("OTEL_SERVICE_NAME", "order-checkout-api"),
            "service.version": os.getenv("OTEL_SERVICE_VERSION", "1.4.2"),
            "deployment.environment.name": os.getenv("DEPLOYMENT_ENV", "production"),
        }
    )
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app)
    return True
