"""End-to-end unittest suite verifying W3C TraceContext, BackgroundTasks propagation,
nested span timing, error span recording, trace-correlated JSON logs, and OTLP/JSON export.
"""

from __future__ import annotations

import json
import unittest
from typing import Any, Dict, List, Tuple

from fastapi.testclient import TestClient

from app.main import create_app
from app.telemetry import (
    OTLPHttpJsonExporter,
    SpanKind,
    StatusCode,
    Tracer,
    parse_traceparent,
)


class FastAPIOpenTelemetryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.captured_logs: List[str] = []
        self.exported_http_calls: List[Tuple[str, Dict[str, str], Dict[str, Any]]] = []

        def fake_transport(url: str, headers: Dict[str, str], body: bytes) -> int:
            self.exported_http_calls.append((url, headers, json.loads(body.decode("utf-8"))))
            return 200

        self.otlp_exporter = OTLPHttpJsonExporter(
            endpoint="http://otel-collector:4318/v1/traces",
            headers={"signoz-ingestion-key": "test-signoz-key"},
            transport=fake_transport,
        )
        self.tracer = Tracer(
            service_name="order-checkout-api",
            service_version="1.4.2",
            environment="test",
            exporters=[self.otlp_exporter],
        )
        self.app = create_app(tracer=self.tracer, log_records=self.captured_logs)
        self.client = TestClient(self.app)

    def test_health_endpoint_generates_valid_w3c_traceparent(self) -> None:
        resp = self.client.get("/health")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["status"], "ok")
        self.assertIn("traceparent", resp.headers)

        parsed = parse_traceparent(resp.headers["traceparent"])
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed.trace_id, body["trace_id"])

        spans = self.tracer.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        self.assertEqual(spans[0].name, "GET /health")
        self.assertEqual(spans[0].kind, SpanKind.SERVER)
        self.assertEqual(spans[0].attributes["http.route"], "/health")

    def test_w3c_traceparent_propagation_and_background_task_child_span(self) -> None:
        incoming_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
        incoming_parent_span = "00f067aa0ba902b7"
        incoming_header = f"00-{incoming_trace_id}-{incoming_parent_span}-01"

        resp = self.client.post(
            "/orders",
            headers={"traceparent": incoming_header, "tracestate": "vendor=edge-gw"},
            json={
                "customer_id": "cust_42",
                "sku": "PRO-ANNUAL",
                "quantity": 2,
                "tier": "enterprise",
                "background_trace_mode": "child_span",
                "simulate_slow_payment_ms": 45,
            },
        )
        self.assertEqual(resp.status_code, 201)
        data = resp.json()
        self.assertEqual(data["trace_id"], incoming_trace_id)
        # 2 * 19900 * 0.85 = 33830 (15% enterprise discount)
        self.assertEqual(data["total_cents"], 33830)

        # Verify response traceparent carries the exact same trace ID
        resp_ctx = parse_traceparent(resp.headers["traceparent"])
        self.assertIsNotNone(resp_ctx)
        assert resp_ctx is not None
        self.assertEqual(resp_ctx.trace_id, incoming_trace_id)

        # Verify background task ran and marked webhook_dispatched=True
        get_resp = self.client.get(f"/orders/{data['order_id']}")
        self.assertEqual(get_resp.status_code, 200)
        self.assertTrue(get_resp.json()["webhook_dispatched"])

        # Inspect spans created during POST /orders (first 4 spans before GET /orders/{order_id})
        order_spans = [
            s for s in self.tracer.memory_exporter.get_finished_spans()
            if s.context.trace_id == incoming_trace_id
        ]
        by_name = {s.name: s for s in order_spans}
        self.assertSetEqual(
            set(by_name.keys()),
            {
                "POST /orders",
                "db.inventory.reserve",
                "http.client.payment_gateway.authorize",
                "background.invoice_webhook.dispatch",
            },
        )

        server_span = by_name["POST /orders"]
        db_span = by_name["db.inventory.reserve"]
        pay_span = by_name["http.client.payment_gateway.authorize"]
        bg_span = by_name["background.invoice_webhook.dispatch"]

        # Parent-child lineage check
        self.assertEqual(server_span.parent_span_id, incoming_parent_span)
        self.assertEqual(db_span.parent_span_id, server_span.context.span_id)
        self.assertEqual(pay_span.parent_span_id, server_span.context.span_id)
        self.assertEqual(bg_span.parent_span_id, server_span.context.span_id)

        # Monotonic timing & tail-latency event checks
        for sp in order_spans:
            self.assertGreater(sp.end_time_unix_nano or 0, sp.start_time_unix_nano)
        self.assertGreaterEqual(pay_span.duration_ms, 40.0)
        self.assertEqual(pay_span.attributes["payment.attempts"], 2)
        self.assertTrue(any(ev.name == "payment.gateway.retry" for ev in pay_span.events))

        # Structured log trace correlation check
        parsed_logs = [json.loads(line) for line in self.captured_logs]
        self.assertGreaterEqual(len(parsed_logs), 2)
        for entry in parsed_logs:
            self.assertEqual(entry["trace_id"], incoming_trace_id)
            self.assertEqual(len(entry["span_id"]), 16)
            self.assertEqual(entry["service.name"], "order-checkout-api")

    def test_background_task_span_link_mode_decouples_trace_duration(self) -> None:
        resp = self.client.post(
            "/orders",
            json={
                "customer_id": "cust_link",
                "sku": "STARTER-MONTHLY",
                "quantity": 1,
                "tier": "standard",
                "background_trace_mode": "span_link",
            },
        )
        self.assertEqual(resp.status_code, 201)
        http_trace_id = resp.json()["trace_id"]

        spans = self.tracer.memory_exporter.get_finished_spans()
        server_span = next(s for s in spans if s.name == "POST /orders")
        bg_span = next(s for s in spans if s.name == "background.invoice_webhook.dispatch")

        # Span-link mode creates a brand-new root trace linked back to the HTTP server span
        self.assertNotEqual(bg_span.context.trace_id, http_trace_id)
        self.assertIsNone(bg_span.parent_span_id)
        self.assertEqual(len(bg_span.links), 1)
        self.assertEqual(bg_span.links[0].trace_id, http_trace_id)
        self.assertEqual(bg_span.links[0].span_id, server_span.context.span_id)

    def test_payment_failure_records_error_status_and_exception_event(self) -> None:
        resp = self.client.post(
            "/orders",
            json={
                "customer_id": "cust_fail",
                "sku": "ENTERPRISE-SEAT",
                "quantity": 1,
                "tier": "enterprise",
                "simulate_payment_failure": True,
            },
        )
        self.assertEqual(resp.status_code, 502)

        spans = self.tracer.memory_exporter.get_finished_spans()
        pay_span = next(s for s in spans if s.name == "http.client.payment_gateway.authorize")
        server_span = next(s for s in spans if s.name == "POST /orders")

        self.assertEqual(pay_span.status_code, StatusCode.ERROR)
        self.assertIn("502 Bad Gateway", pay_span.status_message)
        exc_events = [ev for ev in pay_span.events if ev.name == "exception"]
        self.assertEqual(len(exc_events), 1)
        self.assertIn("PaymentGatewayError", exc_events[0].attributes["exception.type"])
        self.assertEqual(server_span.status_code, StatusCode.ERROR)
        self.assertEqual(server_span.attributes["http.response.status_code"], 502)

    def test_otlp_json_payload_schema_and_signoz_ingestion_header(self) -> None:
        resp = self.client.get("/health")
        self.assertEqual(resp.status_code, 200)

        # Verify OTLP HTTP exporter sent valid ExportTraceServiceRequest to /v1/traces
        self.assertGreaterEqual(len(self.exported_http_calls), 1)
        url, headers, payload = self.exported_http_calls[-1]
        self.assertEqual(url, "http://otel-collector:4318/v1/traces")
        self.assertEqual(headers["Content-Type"], "application/json")
        self.assertEqual(headers["signoz-ingestion-key"], "test-signoz-key")

        # Validate OTLP/JSON v1 schema structure
        self.assertIn("resourceSpans", payload)
        rs = payload["resourceSpans"][0]
        resource_attrs = {a["key"]: a["value"] for a in rs["resource"]["attributes"]}
        self.assertEqual(resource_attrs["service.name"], {"stringValue": "order-checkout-api"})
        self.assertEqual(resource_attrs["telemetry.sdk.language"], {"stringValue": "python"})

        scope_spans = rs["scopeSpans"][0]
        self.assertIn("scope", scope_spans)
        span_obj = scope_spans["spans"][0]
        for required_key in (
            "traceId",
            "spanId",
            "name",
            "kind",
            "startTimeUnixNano",
            "endTimeUnixNano",
            "attributes",
            "status",
        ):
            self.assertIn(required_key, span_obj)
        self.assertIsInstance(span_obj["startTimeUnixNano"], str)
        self.assertEqual(len(span_obj["traceId"]), 32)
        self.assertEqual(len(span_obj["spanId"]), 16)

        # Verify /debug/spans endpoint also returns valid OTLP JSON
        debug_resp = self.client.get("/debug/spans")
        self.assertEqual(debug_resp.status_code, 200)
        self.assertIn("resourceSpans", debug_resp.json())

    def test_invalid_traceparent_falls_back_to_fresh_trace(self) -> None:
        # All-zero trace ID is invalid per W3C Trace Context spec
        bad_header = "00-00000000000000000000000000000000-00f067aa0ba902b7-01"
        resp = self.client.get("/health", headers={"traceparent": bad_header})
        self.assertEqual(resp.status_code, 200)
        self.assertNotEqual(resp.json()["trace_id"], "0" * 32)
        self.assertEqual(len(resp.json()["trace_id"]), 32)


if __name__ == "__main__":
    unittest.main()
