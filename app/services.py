"""Simulated microservice domain operations for order processing and background dispatch."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Dict, Optional

from app.telemetry import SpanKind, SpanLink, StatusCode, Tracer, parse_traceparent

logger = logging.getLogger("order_checkout.services")


class PaymentGatewayError(RuntimeError):
    """Raised when the upstream payment gateway rejects or times out."""


@dataclass
class OrderRecord:
    order_id: str
    customer_id: str
    sku: str
    quantity: int
    tier: str
    total_cents: int
    status: str
    webhook_dispatched: bool = False
    trace_id: str = ""


SKU_CATALOG_CENTS: Dict[str, int] = {
    "STARTER-MONTHLY": 2900,
    "PRO-ANNUAL": 19900,
    "ENTERPRISE-SEAT": 49900,
}


class OrderRepository:
    def __init__(self) -> None:
        self._orders: Dict[str, OrderRecord] = {}

    def save(self, order: OrderRecord) -> None:
        self._orders[order.order_id] = order

    def get(self, order_id: str) -> Optional[OrderRecord]:
        return self._orders.get(order_id)

    def clear(self) -> None:
        self._orders.clear()


async def price_and_reserve_inventory(
    tracer: Tracer,
    sku: str,
    quantity: int,
    tier: str,
) -> int:
    """Nested DB/inventory span illustrating semantic DB attributes."""
    with tracer.start_as_current_span(
        "db.inventory.reserve",
        kind=SpanKind.CLIENT,
        attributes={
            "db.system": "postgresql",
            "db.operation.name": "UPDATE",
            "db.collection.name": "inventory_items",
            "inventory.sku": sku,
            "inventory.quantity": quantity,
            "order.tier": tier,
        },
    ) as span:
        await asyncio.sleep(0.018)
        unit_price = SKU_CATALOG_CENTS.get(sku)
        if unit_price is None:
            err = ValueError(f"Unknown SKU: {sku}")
            span.record_exception(err)
            raise err
        discount_pct = 15 if tier == "enterprise" else 0
        total_cents = int(unit_price * quantity * (100 - discount_pct) / 100)
        span.set_attribute("order.discount_pct", discount_pct)
        span.set_attribute("order.total_cents", total_cents)
        return total_cents


async def authorize_payment(
    tracer: Tracer,
    customer_id: str,
    total_cents: int,
    *,
    simulate_slow_payment_ms: int = 0,
    simulate_payment_failure: bool = False,
) -> str:
    """Upstream payment gateway span demonstrating tail-latency and retry visibility."""
    with tracer.start_as_current_span(
        "http.client.payment_gateway.authorize",
        kind=SpanKind.CLIENT,
        attributes={
            "http.request.method": "POST",
            "server.address": "payments.internal.svc",
            "payment.customer_id": customer_id,
            "payment.amount_cents": total_cents,
        },
    ) as span:
        attempts = 1
        if simulate_slow_payment_ms > 0:
            # Simulates a hidden retry / connection-pool stall causing p99 tail spikes
            attempts = 2
            span.add_event(
                "payment.gateway.retry",
                {"retry.attempt": 1, "retry.reason": "connection_pool_wait"},
            )
            await asyncio.sleep(min(simulate_slow_payment_ms, 500) / 1000.0)
        else:
            await asyncio.sleep(0.005)

        span.set_attribute("payment.attempts", attempts)

        if simulate_payment_failure:
            span.set_attribute("http.response.status_code", 502)
            logger.error(
                "Payment gateway returned 502 Bad Gateway",
                extra={
                    "structured_fields": {
                        "customer_id": customer_id,
                        "amount_cents": total_cents,
                        "gateway_status": 502,
                    }
                },
            )
            raise PaymentGatewayError("Upstream payment gateway returned 502 Bad Gateway")

        span.set_attribute("http.response.status_code", 200)
        auth_code = f"auth_{uuid.uuid4().hex[:10]}"
        span.set_attribute("payment.auth_code", auth_code)
        logger.info(
            "Payment authorized",
            extra={
                "structured_fields": {
                    "customer_id": customer_id,
                    "amount_cents": total_cents,
                    "attempts": attempts,
                }
            },
        )
        return auth_code


async def dispatch_invoice_webhook(
    tracer: Tracer,
    repo: OrderRepository,
    order_id: str,
    carrier: Dict[str, str],
    *,
    trace_mode: str = "child_span",
    simulate_bg_delay_ms: int = 12,
) -> None:
    """Post-response FastAPI BackgroundTask that explicitly restores W3C trace context.

    Why this matters: Starlette runs BackgroundTasks *after* the HTTP response body has
    flushed. Carrying `traceparent` explicitly guarantees the background work never
    becomes an orphaned trace in SigNoz, while `trace_mode` lets teams choose between:
      - "child_span": attaches directly under the HTTP server span (single waterfall)
      - "span_link": starts a decoupled root trace with an OTLP SpanLink back to the HTTP
                     span so slow background jobs do not skew HTTP trace duration histograms.
    """
    origin_ctx = parse_traceparent(carrier.get("traceparent"), carrier.get("tracestate", ""))
    span_kwargs: Dict[str, object] = {
        "kind": SpanKind.CONSUMER,
        "attributes": {
            "messaging.system": "fastapi.background_tasks",
            "messaging.operation.type": "process",
            "background.task_name": "dispatch_invoice_webhook",
            "background.trace_mode": trace_mode,
            "order.id": order_id,
        },
    }
    if trace_mode == "span_link" and origin_ctx is not None:
        span_kwargs["new_root"] = True
        span_kwargs["links"] = [
            SpanLink(
                trace_id=origin_ctx.trace_id,
                span_id=origin_ctx.span_id,
                attributes={"link.relationship": "triggered_by_http_request"},
            )
        ]
    elif origin_ctx is not None:
        span_kwargs["parent_context"] = origin_ctx

    with tracer.start_as_current_span("background.invoice_webhook.dispatch", **span_kwargs) as span:
        t0 = time.perf_counter()
        await asyncio.sleep(min(simulate_bg_delay_ms, 200) / 1000.0)
        order = repo.get(order_id)
        if order is not None:
            order.webhook_dispatched = True
            span.set_attribute("order.webhook_dispatched", True)
        else:
            span.set_status(StatusCode.ERROR, "Order missing during background dispatch")
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        span.set_attribute("webhook.delivery_ms", elapsed_ms)
        logger.info(
            "Background invoice webhook dispatched",
            extra={
                "structured_fields": {
                    "order_id": order_id,
                    "trace_mode": trace_mode,
                    "delivery_ms": elapsed_ms,
                }
            },
        )
