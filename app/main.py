"""FastAPI order-checkout microservice instrumented for OpenTelemetry and SigNoz."""

from __future__ import annotations

import logging
import os
import uuid
from typing import Any, Dict, Literal, Optional

from fastapi import BackgroundTasks, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field

from app.services import (
    OrderRecord,
    OrderRepository,
    PaymentGatewayError,
    authorize_payment,
    dispatch_invoice_webhook,
    price_and_reserve_inventory,
)
from app.telemetry import (
    OTLPHttpJsonExporter,
    SpanKind,
    StatusCode,
    TraceCorrelatedJsonFormatter,
    Tracer,
)


class CreateOrderRequest(BaseModel):
    customer_id: str = Field(..., min_length=2, max_length=64)
    sku: str = Field(..., min_length=2, max_length=64)
    quantity: int = Field(default=1, ge=1, le=100)
    tier: Literal["standard", "enterprise"] = "standard"
    background_trace_mode: Optional[Literal["child_span", "span_link"]] = None
    simulate_slow_payment_ms: int = Field(default=0, ge=0, le=500)
    simulate_payment_failure: bool = False


class OrderResponse(BaseModel):
    order_id: str
    status: str
    total_cents: int
    auth_code: str
    trace_id: str


def create_app(
    *,
    tracer: Optional[Tracer] = None,
    repository: Optional[OrderRepository] = None,
    log_records: Optional[list[str]] = None,
) -> FastAPI:
    otlp_exporter = OTLPHttpJsonExporter()
    active_tracer = tracer or Tracer(
        service_name=os.getenv("OTEL_SERVICE_NAME", "order-checkout-api"),
        service_version=os.getenv("OTEL_SERVICE_VERSION", "1.4.2"),
        environment=os.getenv("DEPLOYMENT_ENV", "production"),
        exporters=[otlp_exporter] if otlp_exporter.endpoint else [],
    )
    active_repo = repository or OrderRepository()

    # Configure structured trace-correlated JSON logging
    formatter = TraceCorrelatedJsonFormatter(active_tracer)
    app_logger = logging.getLogger("order_checkout")
    app_logger.setLevel(logging.INFO)
    app_logger.handlers.clear()

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    app_logger.addHandler(stream_handler)

    if log_records is not None:
        class _ListCaptureHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                log_records.append(formatter.format(record))

        app_logger.addHandler(_ListCaptureHandler())

    app = FastAPI(
        title="Order Checkout Microservice (OpenTelemetry + SigNoz Demo)",
        version="1.4.2",
    )
    app.state.tracer = active_tracer
    app.state.repository = active_repo

    @app.middleware("http")
    async def otel_http_tracing_middleware(request: Request, call_next: Any) -> Response:
        incoming_ctx = active_tracer.extract_context(request.headers)
        span_name = f"{request.method} {request.url.path}"
        with active_tracer.start_as_current_span(
            span_name,
            kind=SpanKind.SERVER,
            parent_context=incoming_ctx,
            attributes={
                "http.request.method": request.method,
                "url.path": request.url.path,
                "url.scheme": request.url.scheme,
                "network.protocol.version": request.scope.get("http_version", "1.1"),
            },
        ) as span:
            response = await call_next(request)
            route = request.scope.get("route")
            if route is not None and getattr(route, "path", None):
                # Follow OTel HTTP semantic conventions: low-cardinality route template
                span.name = f"{request.method} {route.path}"
                span.set_attribute("http.route", route.path)
            span.set_attribute("http.response.status_code", response.status_code)
            if response.status_code >= 500:
                span.set_status(StatusCode.ERROR, f"HTTP {response.status_code}")
            response.headers["traceparent"] = span.context.to_traceparent()
            return response

    @app.get("/health")
    async def health() -> Dict[str, str]:
        ctx = active_tracer.current_context()
        return {
            "status": "ok",
            "service": active_tracer.resource_attributes["service.name"],
            "trace_id": ctx.trace_id if ctx else "",
        }

    @app.post("/orders", response_model=OrderResponse, status_code=201)
    async def create_order(
        payload: CreateOrderRequest,
        background_tasks: BackgroundTasks,
    ) -> OrderResponse:
        current_span = active_tracer.current_span()
        if current_span is not None:
            current_span.set_attributes(
                {
                    "order.customer_id": payload.customer_id,
                    "order.sku": payload.sku,
                    "order.tier": payload.tier,
                }
            )

        try:
            total_cents = await price_and_reserve_inventory(
                active_tracer,
                sku=payload.sku,
                quantity=payload.quantity,
                tier=payload.tier,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        try:
            auth_code = await authorize_payment(
                active_tracer,
                customer_id=payload.customer_id,
                total_cents=total_cents,
                simulate_slow_payment_ms=payload.simulate_slow_payment_ms,
                simulate_payment_failure=payload.simulate_payment_failure,
            )
        except PaymentGatewayError as exc:
            if current_span is not None:
                current_span.record_exception(exc)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

        order_id = f"ord_{uuid.uuid4().hex[:12]}"
        ctx = active_tracer.current_context()
        trace_id = ctx.trace_id if ctx else ""
        order = OrderRecord(
            order_id=order_id,
            customer_id=payload.customer_id,
            sku=payload.sku,
            quantity=payload.quantity,
            tier=payload.tier,
            total_cents=total_cents,
            status="confirmed",
            trace_id=trace_id,
        )
        active_repo.save(order)

        # Capture W3C TraceContext carrier BEFORE returning the HTTP response
        carrier: Dict[str, str] = {}
        active_tracer.inject_headers(carrier)
        trace_mode = payload.background_trace_mode or os.getenv(
            "BACKGROUND_TRACE_MODE", "child_span"
        )
        background_tasks.add_task(
            dispatch_invoice_webhook,
            active_tracer,
            active_repo,
            order_id,
            carrier,
            trace_mode=trace_mode,
        )

        return OrderResponse(
            order_id=order_id,
            status=order.status,
            total_cents=total_cents,
            auth_code=auth_code,
            trace_id=trace_id,
        )

    @app.get("/orders/{order_id}")
    async def get_order(order_id: str) -> Dict[str, Any]:
        order = active_repo.get(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        return {
            "order_id": order.order_id,
            "customer_id": order.customer_id,
            "sku": order.sku,
            "quantity": order.quantity,
            "tier": order.tier,
            "total_cents": order.total_cents,
            "status": order.status,
            "webhook_dispatched": order.webhook_dispatched,
            "trace_id": order.trace_id,
        }

    @app.get("/debug/spans")
    async def debug_spans() -> Dict[str, Any]:
        return active_tracer.export_memory_otlp_payload()

    return app


app = create_app()
