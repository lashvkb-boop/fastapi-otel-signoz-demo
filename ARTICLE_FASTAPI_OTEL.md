# Instrumenting FastAPI Microservices with OpenTelemetry and SigNoz: Propagating Context Across Background Tasks and Catching Hidden Tail Latency

By the end of this guide, you will instrument a Python 3.12 FastAPI microservice with OpenTelemetry, propagate W3C TraceContext reliably across `BackgroundTasks` without creating orphan traces or skewing HTTP latency percentiles, emit trace-correlated JSON logs, and export OTLP traces through a tail-sampling OpenTelemetry Collector into SigNoz.

Most FastAPI observability tutorials stop right after `opentelemetry-instrument uvicorn app.main:app`. That gets spans onto a dashboard in five minutes, which is great for a demo. The trouble starts during your first real production incident:

1. **Broken or misleading background traces.** Starlette executes FastAPI `BackgroundTasks` *after* the ASGI response body finishes flushing. Depending on whether the background callable is `async` or runs in Starlette's threadpool, naive instrumentation either detaches the task into an orphaned root trace or forces the trace waterfall to stay open for seconds after the client already received `201 Created`.
2. **Hidden tail latency inside healthy p50 endpoints.** Your `POST /orders` endpoint shows a calm 38 ms median, while enterprise customers complain about intermittent 400+ ms stalls caused by silent downstream retries or connection pool waits. Without semantic span attributes and span events, every slow trace looks identical in aggregate metrics.
3. **Unlinked logs during 5xx spikes.** When a payment gateway returns `502 Bad Gateway`, engineers waste ten minutes grepping container stdout by timestamp because application logs lack `trace_id` and `span_id`.

Let's build a real order-checkout service (`order-checkout-api`) that solves all three problems cleanly and verifies every telemetry invariant with automated tests before a single container ships to production.

---

## Architecture Overview

Our demo service processes `POST /orders` through three distinct execution boundaries: a simulated PostgreSQL inventory reservation, an upstream HTTP payment authorization (with controllable retry stalls and `502` failures), and a post-response `BackgroundTasks` webhook dispatcher.

```text
Incoming Request (with optional W3C `traceparent` header)
        │
        ▼
┌──────────────────────────────────────────────────────────┐
│ FastAPI ASGI Middleware (`POST /orders`, SpanKind.SERVER)│
│  ├─ 1. db.inventory.reserve          (SpanKind.CLIENT)   │
│  ├─ 2. http.client.payment_gateway   (SpanKind.CLIENT)   │
│  │      └─ event: payment.gateway.retry                  │
│  └─ Inject W3C carrier dict BEFORE returning HTTP 201    │
└─────────────────────────┬────────────────────────────────┘
                          │ (Response flushed to caller)
                          ▼
┌──────────────────────────────────────────────────────────┐
│ Starlette BackgroundTasks (`background.invoice_webhook`) │
│  ├─ Mode A (child_span): same traceId, parent = HTTP     │
│  └─ Mode B (span_link):  new traceId + OTLP SpanLink     │
└─────────────────────────┬────────────────────────────────┘
                          │ OTLP/HTTP JSON (POST :4318/v1/traces)
                          ▼
┌──────────────────────────────────────────────────────────┐
│ OpenTelemetry Collector (memory_limiter → tail_sampling) │
│  • Keeps 100% of ERROR traces & latency > 250 ms         │
│  • Samples 20% of healthy baseline traffic               │
└─────────────────────────┬────────────────────────────────┘
                          │ OTLP/gRPC (signoz-ingestion-key)
                          ▼
               SigNoz (Traces, Flamegraphs, Logs)
```

Why put an OpenTelemetry Collector in front of SigNoz instead of sending spans directly from every Uvicorn worker? Two reasons:

- **Tail-based sampling.** Head sampling at the SDK level throws away 80% of traces *before* you know whether a request failed or hit p99 latency. The Collector's `tail_sampling` processor buffers spans briefly in memory so you can retain 100% of errors and slow outliers while cutting storage spend on normal traffic.
- **Decoupled retries and credentials.** Keeping `signoz-ingestion-key` inside the Collector keeps application pods agnostic to whether they talk to SigNoz Cloud or a self-hosted ClickHouse cluster.

---

## Prerequisites and Project Layout

To run the local verification suite and export real spans to SigNoz, make sure you have:

- **Python 3.12.10** with `fastapi>=0.115.0` and `uvicorn>=0.32.0` for local execution and tests
- **Docker Compose v2** (optional, required only when running the local OpenTelemetry Collector container)
- A **SigNoz Cloud** ingestion key or a **self-hosted SigNoz Community Edition** instance

You can inspect and run the complete working repository inside `otel_fastapi_demo/`:

```text
otel_fastapi_demo/
├── app/
│   ├── telemetry.py            # W3C TraceContext, OTLP/HTTP JSON exporter, OTel SDK hook
│   ├── services.py             # Inventory DB, payment gateway retry/failure, background webhook
│   └── main.py                 # FastAPI app, ASGI tracing middleware, /orders & /debug/spans
├── tests/
│   └── test_tracing.py         # Deterministic unittest verification suite
├── docker-compose.yml          # FastAPI service + OTel Collector wired to SigNoz
├── otel-collector-config.yaml  # Tail sampling + SigNoz OTLP exporter config
├── Dockerfile
└── requirements.txt
```

For production deployments, `requirements.txt` pins both the FastAPI runtime and the official OpenTelemetry Python distribution:

```text
fastapi>=0.115.0,<1.0.0
uvicorn[standard]>=0.32.0,<1.0.0
pydantic>=2.9.0,<3.0.0
httpx>=0.27.0,<1.0.0

opentelemetry-distro>=0.50b0
opentelemetry-exporter-otlp>=1.29.0
opentelemetry-instrumentation-fastapi>=0.50b0
opentelemetry-instrumentation-httpx>=0.50b0
opentelemetry-instrumentation-logging>=0.50b0
```

A practical design detail worth adopting in your own services: we implement a strict W3C TraceContext + OTLP/HTTP JSON (`v1/traces`) telemetry module alongside a `setup_production_otel(app)` helper that wires `TracerProvider`, `BatchSpanProcessor`, `OTLPSpanExporter`, and `FastAPIInstrumentor` when the OpenTelemetry SDK is installed. That lets our CI test suite assert exact OTLP wire payloads (`resourceSpans`, `parentSpanId`, `links`, `events`, and `signoz-ingestion-key` headers) in 250 milliseconds without mocking half the SDK internals.

---

## Step 1: Handling W3C TraceContext and Sub-Millisecond Timing Accurately

When an API gateway, Envoy proxy, or upstream service calls FastAPI, it sends a W3C `traceparent` header shaped like:

```text
00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
│  │                                │                └─ trace-flags (01 = sampled)
│  │                                └─ parent-id (16 lowercase hex chars)
│  └─ trace-id (32 lowercase hex chars)
└─ version (00)
```

Per the W3C Trace Context Level 1 specification, an all-zero `trace-id`, an all-zero `parent-id`, or version `ff` must be rejected cleanly by starting a fresh root trace rather than propagating corrupted IDs into SigNoz.

Another subtle detail shows up when engineers run FastAPI locally on Windows or inside virtualized containers with coarse wall-clock ticks: `time.time_ns()` alone can quantize short spans (under 15 ms) to zero duration, breaking SigNoz waterfall rendering. Anchoring the span's start timestamp with `time.time_ns()` and computing `endTimeUnixNano` from a `time.perf_counter_ns()` delta (the exact pattern used inside the official OpenTelemetry Python SDK) guarantees monotonic, sub-millisecond durations across Linux, macOS, and Windows:

```python
# app/telemetry.py (excerpt)
def end(self) -> None:
    if not self._ended:
        elapsed_ns = max(1, time.perf_counter_ns() - self._start_perf_ns)
        self.end_time_unix_nano = self.start_time_unix_nano + elapsed_ns
        self._ended = True
```

Inside `app/main.py`, the HTTP middleware extracts inbound W3C context, creates a `SpanKind.SERVER` span, normalizes the span name to the low-cardinality FastAPI route template (`POST /orders` or `GET /orders/{order_id}` instead of `/orders/ord_577a976382dc`), records 5xx status codes as `StatusCode.ERROR`, and echoes `traceparent` back in the HTTP response headers so frontend apps or API callers can log the exact trace ID for support tickets:

```python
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
            span.name = f"{request.method} {route.path}"
            span.set_attribute("http.route", route.path)
        span.set_attribute("http.response.status_code", response.status_code)
        if response.status_code >= 500:
            span.set_status(StatusCode.ERROR, f"HTTP {response.status_code}")
        response.headers["traceparent"] = span.context.to_traceparent()
        return response
```

Never skip route template normalization (`request.scope.get("route").path`). If you leave raw IDs in the span name, SigNoz's service operation breakdown explodes into thousands of unique operation names and loses per-endpoint p95/p99 rollups.

---

## Step 2: Propagating Trace Context Across FastAPI `BackgroundTasks` (Child Span vs. Span Link)

Here is the core failure mode most FastAPI teams encounter in production.

Inside `POST /orders`, the handler validates inventory, authorizes payment, saves the order, and schedules an asynchronous invoice webhook via `background_tasks.add_task(...)`. When the route returns `OrderResponse`, Starlette flushes the HTTP `201 Created` response, our HTTP middleware exits its `with` block (ending the `POST /orders` span and resetting the `ContextVar`), and *only then* does Starlette invoke the background coroutine.

If `dispatch_invoice_webhook` calls `tracer.start_as_current_span(...)` without an explicit carrier, `_CURRENT_SPAN.get()` returns `None`. The webhook then starts a disconnected root trace with a random `traceId`. Worse, if you run a synchronous background task (`def send_email(...)`), Starlette executes it on an AnyIO worker thread where context propagation behaves differently across Python and Starlette versions.

### The Reliable Fix: Explicit W3C Carrier Injection

Before returning from the route handler, inject the active span context into a plain dictionary (`carrier: dict[str, str] = {}`):

```python
# app/main.py — inside POST /orders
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
```

If you are using the official OpenTelemetry Python SDK directly, the equivalent two lines are:

```python
from opentelemetry.propagate import inject, extract

carrier: dict[str, str] = {}
inject(carrier)  # writes W3C traceparent/tracestate into carrier
# Inside the background task:
ctx = extract(carrier)
with tracer.start_as_current_span("background.invoice_webhook.dispatch", context=ctx):
    ...
```

### Choosing Between `child_span` and `span_link`

Once you restore `origin_ctx` inside the background worker, you face an architectural choice that directly affects how SigNoz displays traces and computes duration:

| Strategy | Trace ID | Parent Relationship | Best Used When | Trade-off in SigNoz |
| :--- | :--- | :--- | :--- | :--- |
| **`child_span`** | Same as HTTP request | `parentSpanId` = HTTP server span ID | Short post-response hooks (< 500 ms) like webhook notifications or cache invalidation | Appears in one unified flamegraph right after `POST /orders` closes; very easy to debug, but total trace duration includes background execution time |
| **`span_link`** | Fresh root `traceId` | `parentSpanId` omitted; OTLP `links[]` references HTTP `(traceId, spanId)` | Long-running exports, PDF generation, LLM summarization, or retried queue jobs (seconds to minutes) | Keeps HTTP trace duration clean and prevents oversized traces from hitting Collector memory limits; engineers click the **Span Link** in SigNoz to jump between the HTTP request and background job |

Our `dispatch_invoice_webhook` function supports both modes via configuration (`BACKGROUND_TRACE_MODE=child_span|span_link`):

```python
# app/services.py (excerpt)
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
```

A useful rule of thumb: default to `child_span` for fast fire-and-forget callbacks under half a second, and switch to `span_link` the moment a background job performs retries, batch writes, or external API calls whose tail latency could exceed your Collector's `tail_sampling.decision_wait` window (10 seconds in our config).

---

## Step 3: Surfacing Hidden Tail Latency and Structured Error Correlation

To demonstrate how semantic attributes expose p99 bottlenecks, `authorize_payment` records a span event whenever an upstream connection-pool wait triggers a retry, attaches `payment.attempts` as an integer attribute, and emits structured JSON logs enriched with the active `trace_id` and `span_id`:

```python
# app/services.py (excerpt)
if simulate_slow_payment_ms > 0:
    attempts = 2
    span.add_event(
        "payment.gateway.retry",
        {"retry.attempt": 1, "retry.reason": "connection_pool_wait"},
    )
    await asyncio.sleep(min(simulate_slow_payment_ms, 500) / 1000.0)
```

Meanwhile, `TraceCorrelatedJsonFormatter` hooks into Python's standard `logging` module and pulls the active span straight from `ContextVar`:

```python
# app/telemetry.py (excerpt)
class TraceCorrelatedJsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        ctx = self._tracer.current_context()
        payload = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))
            + f".{int(record.msecs):03d}Z",
            "severity": record.levelname,
            "logger": record.name,
            "service.name": self._tracer.resource_attributes["service.name"],
            "message": record.getMessage(),
            "trace_id": ctx.trace_id if ctx else "",
            "span_id": ctx.span_id if ctx else "",
        }
        ...
```

When SigNoz ingests container JSON logs (via the OpenTelemetry Collector `filelog` receiver or Docker log driver) and parses `trace_id` and `span_id`, clicking **Logs** on any trace detail page automatically scopes the log viewer to the exact request and its background task.

---

## Step 4: Wiring the Service to SigNoz with Tail Sampling

Let's look at the two configuration files that take this microservice from local development to production SigNoz ingestion.

First, `otel-collector-config.yaml` exposes OTLP gRPC (`4317`) and OTLP HTTP (`4318`), applies a `memory_limiter`, filters traces through `tail_sampling`, batches them, and forwards to SigNoz using the required `signoz-ingestion-key` header:

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  memory_limiter:
    check_interval: 2s
    limit_mib: 512
    spike_limit_mib: 128

  tail_sampling:
    decision_wait: 10s
    num_traces: 50000
    policies:
      - name: errors-policy
        type: status_code
        status_code:
          status_codes: [ERROR]
      - name: high-latency-tail-policy
        type: latency
        latency:
          threshold_ms: 250
      - name: baseline-probabilistic
        type: probabilistic
        probabilistic:
          sampling_percentage: 20

  batch:
    send_batch_size: 512
    timeout: 2s

exporters:
  otlp/signoz:
    endpoint: ${env:SIGNOZ_OTLP_ENDPOINT}
    tls:
      insecure: false
    headers:
      signoz-ingestion-key: ${env:SIGNOZ_INGESTION_KEY}

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [memory_limiter, tail_sampling, batch]
      exporters: [otlp/signoz]
```

> **Note for Self-Hosted SigNoz Community Edition:** Self-hosted SigNoz collectors do not require `signoz-ingestion-key` and typically listen over internal Docker networks without TLS. Set `SIGNOZ_OTLP_ENDPOINT=signoz-otel-collector:4317` and change `tls.insecure` to `true`. For SigNoz Cloud, use `ingest.<region>.signoz.cloud:443` (such as `ingest.us.signoz.cloud:443`, `ingest.eu.signoz.cloud:443`, or `ingest.in.signoz.cloud:443`) with `tls.insecure: false`.

Bring up both containers with Docker Compose:

```bash
export SIGNOZ_OTLP_ENDPOINT="ingest.us.signoz.cloud:443"
export SIGNOZ_INGESTION_KEY="your-actual-signoz-ingestion-key"
docker compose up --build
```

---

## Step 5: Verifying Spans, Logs, and OTLP Payloads with Automated Tests

Never treat telemetry as untested glue code. A single middleware refactor can silently break `traceparent` forwarding or drop background span links for weeks without failing any business-logic test.

Running the repository's `unittest` suite on Python 3.12 exercises every path end-to-end via FastAPI's `TestClient`:

```bash
cd otel_fastapi_demo
python -m unittest discover -s tests -v
```

Actual verified test output from Python 3.12.10:

```text
test_background_task_span_link_mode_decouples_trace_duration ... ok
test_health_endpoint_generates_valid_w3c_traceparent ... ok
test_invalid_traceparent_falls_back_to_fresh_trace ... ok
test_otlp_json_payload_schema_and_signoz_ingestion_header ... ok
test_payment_failure_records_error_status_and_exception_event ... ok
test_w3c_traceparent_propagation_and_background_task_child_span ... ok

----------------------------------------------------------------------
Ran 6 tests in 0.259s

OK
```

Now trigger a checkout request carrying an incoming W3C `traceparent` header and a 120 ms simulated payment gateway stall:

```bash
curl -i -X POST http://127.0.0.1:8000/orders \
  -H "Content-Type: application/json" \
  -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{
    "customer_id": "cust_42",
    "sku": "PRO-ANNUAL",
    "quantity": 2,
    "tier": "enterprise",
    "background_trace_mode": "child_span",
    "simulate_slow_payment_ms": 120
  }'
```

Here is the real span timeline captured from that single request:

```text
db.inventory.reserve                       kind=3 duration_ms= 30.300 parent=e9c8014458ce1852 span=da593592b3294a0c
http.client.payment_gateway.authorize      kind=3 duration_ms=125.194 parent=e9c8014458ce1852 span=b87a9ad93fc8b83e
POST /orders                               kind=2 duration_ms=157.512 parent=00f067aa0ba902b7 span=e9c8014458ce1852
background.invoice_webhook.dispatch        kind=5 duration_ms= 14.336 parent=e9c8014458ce1852 span=9ec26d7921bfc507
```

Look closely at the parent-child graph:

- `POST /orders` (`span=e9c8014458ce1852`) links directly back to the caller's upstream span `00f067aa0ba902b7` inside trace `4bf92f3577b34da6a3ce929d0e0e4736`.
- `db.inventory.reserve` (`30.300 ms`) and `http.client.payment_gateway.authorize` (`125.194 ms`) account for 98.7% of the `157.512 ms` HTTP request time.
- `background.invoice_webhook.dispatch` (`14.336 ms`) ran *after* `POST /orders` ended, yet kept both the exact `traceId` and `parentSpanId=e9c8014458ce1852`.

At the same moment, our structured JSON logger emitted two correlated lines sharing the exact same `trace_id` and each span's individual `span_id`:

```json
{"timestamp":"2026-12-21T14:29:16.731Z","severity":"INFO","logger":"order_checkout.services","service.name":"order-checkout-api","message":"Payment authorized","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"b87a9ad93fc8b83e","customer_id":"cust_42","amount_cents":33830,"attempts":2}
{"timestamp":"2026-12-21T14:29:16.746Z","severity":"INFO","logger":"order_checkout.services","service.name":"order-checkout-api","message":"Background invoice webhook dispatched","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"9ec26d7921bfc507","order_id":"ord_577a976382dc","trace_mode":"child_span","delivery_ms":14.16}
```

And inspecting `/debug/spans` shows the exact OTLP/HTTP JSON (`POST /v1/traces`) structure exported to the Collector for the retried payment span and the background webhook span:

```json
{
  "payment_span": {
    "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
    "spanId": "b87a9ad93fc8b83e",
    "name": "http.client.payment_gateway.authorize",
    "kind": 3,
    "startTimeUnixNano": "1797863356606739200",
    "endTimeUnixNano": "1797863356731932700",
    "attributes": [
      {"key": "http.request.method", "value": {"stringValue": "POST"}},
      {"key": "server.address", "value": {"stringValue": "payments.internal.svc"}},
      {"key": "payment.customer_id", "value": {"stringValue": "cust_42"}},
      {"key": "payment.amount_cents", "value": {"intValue": "33830"}},
      {"key": "payment.attempts", "value": {"intValue": "2"}},
      {"key": "http.response.status_code", "value": {"intValue": "200"}}
    ],
    "events": [
      {
        "timeUnixNano": "1797863356606741400",
        "name": "payment.gateway.retry",
        "attributes": [
          {"key": "retry.attempt", "value": {"intValue": "1"}},
          {"key": "retry.reason", "value": {"stringValue": "connection_pool_wait"}}
        ]
      }
    ],
    "links": [],
    "status": {"code": 1},
    "parentSpanId": "e9c8014458ce1852"
  },
  "background_span": {
    "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
    "spanId": "9ec26d7921bfc507",
    "name": "background.invoice_webhook.dispatch",
    "kind": 5,
    "startTimeUnixNano": "1797863356732235000",
    "endTimeUnixNano": "1797863356746571400",
    "attributes": [
      {"key": "messaging.system", "value": {"stringValue": "fastapi.background_tasks"}},
      {"key": "background.task_name", "value": {"stringValue": "dispatch_invoice_webhook"}},
      {"key": "background.trace_mode", "value": {"stringValue": "child_span"}},
      {"key": "order.webhook_dispatched", "value": {"boolValue": true}},
      {"key": "webhook.delivery_ms", "value": {"doubleValue": 14.16}}
    ],
    "events": [],
    "links": [],
    "status": {"code": 1},
    "parentSpanId": "e9c8014458ce1852"
  }
}
```

---

## Step 6: Isolating Tail Latency and Failures Inside SigNoz

Once spans arrive in SigNoz, three concrete views turn raw telemetry into fast root-cause analysis:

### 1. Pinpoint Retry-Driven Tail Latency in Traces Explorer

Instead of scrolling through hundreds of normal 35 ms orders, filter directly on your custom semantic attributes in SigNoz **Traces**:

```text
serviceName = 'order-checkout-api' AND name = 'http.client.payment_gateway.authorize' AND payment.attempts > 1
```

Group the latency chart by `order.tier` (or `server.address`) and plot **p50**, **p95**, and **p99**. When a connection pool saturation incident begins, `payment.attempts = 2` spikes immediately alongside the `payment.gateway.retry` span event, well before overall HTTP error rates move.

### 2. Inspect the Flamegraph for Post-Response Execution

Open any trace matching `name = 'POST /orders'`. In the SigNoz **Trace Details** flamegraph:

- Under `child_span` mode, `background.invoice_webhook.dispatch` appears cleanly to the right of `http.client.payment_gateway.authorize` right after the `POST /orders` bar closes, immediately showing whether a slow webhook is hogging worker event-loop slots.
- Under `span_link` mode, the HTTP trace stays tightly bounded to the client-visible latency (~157 ms), while clicking the **Linked Traces** chip jumps straight to the decoupled `CONSUMER` trace for the background job.

### 3. Jump from 502 Exceptions Directly to Correlated Logs

Trigger a failure with `"simulate_payment_failure": true`. Both `http.client.payment_gateway.authorize` and `POST /orders` record `status.code = 2 (ERROR)` plus an OpenTelemetry `exception` event containing `exception.type`, `exception.message`, and `exception.stacktrace`.

In SigNoz:
- Filter **Exceptions** by `serviceName = 'order-checkout-api'` to see grouped `PaymentGatewayError` counts across releases (`service.version`).
- Open any failing trace and switch to the **Related Logs** tab to inspect the exact `ERROR` JSON log line (`"gateway_status": 502`, `"amount_cents": 42415`) matched via `trace_id` and `span_id`.
- Add a SigNoz **Alert Rule** on `count(spans)` where `serviceName = 'order-checkout-api' AND hasError = true` (or `p99(durationNano) > 250000000` on `POST /orders`) so on-call engineers receive the offending trace link right in Slack or PagerDuty.

---

## Limitations and When Not to Use This Architecture

Before copying this setup straight into a high-volume cluster, weigh two operational boundaries:

1. **Multi-replica tail-sampling Collectors require trace-ID routing.** A single OpenTelemetry Collector container handles local testing and modest single-service throughput cleanly. Once you run multiple Collector replicas behind a round-robin load balancer, spans from the same `traceId` land on different pods, breaking `tail_sampling` decisions. Add a gateway tier using the Collector's `loadbalancing` exporter (`routing_key: traceID`) ahead of your tail-sampling tier, or switch to head sampling plus span metrics if you need stateless horizontal scaling.
2. **FastAPI `BackgroundTasks` gives you zero durability.** Clean `child_span` or `span_link` propagation makes background failures visible, but an in-process task still disappears if a pod gets `SIGKILL` during a rolling deploy or OOM event. For billing webhooks, receipt emails, or retried side effects, move execution to Celery, ARQ, or a transactional outbox worker and propagate context with `span_link` across the broker boundary.

---

## Production Checklist Before Shipping

Before enabling this instrumentation in a multi-worker FastAPI deployment (`uvicorn --workers 4` or Gunicorn + Uvicorn workers), verify five operational details:

1. **Initialize the TracerProvider per worker process, not pre-fork.** With Gunicorn `--preload`, spawning background exporter threads before `fork()` deadlocks `BatchSpanProcessor` locks in child workers. Use Gunicorn's `post_fork` hook or FastAPI's `lifespan` startup handler.
2. **Keep span attribute cardinality bounded.** Put `order.tier`, `payment.attempts`, and `http.route` on spans for fast filtering in SigNoz; avoid putting high-cardinality UUIDs into span names or metric labels.
3. **Never let observability crash checkout.** Configure short OTLP export timeouts (2–5 seconds) and non-blocking batch queues so a temporary Collector restart drops telemetry gracefully rather than piling up HTTP 500s.
4. **Match Collector `decision_wait` to your background work.** If using `tail_sampling` with `child_span` mode, keep background tasks shorter than `decision_wait` (10 seconds); anything slower belongs in `span_link` mode or a dedicated Celery/ARQ worker queue.
5. **Run tracing assertions in CI.** Keep tests like `test_tracing.py` in your pull-request pipeline so broken `traceparent` headers, unnormalized routes, or orphaned `BackgroundTasks` get caught before merge.

Explicit W3C carrier injection, deliberate `child_span` vs. `span_link` modeling, trace-correlated JSON logs, and Collector tail sampling keep both edge latency and post-response background work visible in SigNoz. Clone the full FastAPI app, Collector config, and automated test suite at [github.com/lashvkb-boop/fastapi-otel-signoz-demo](https://github.com/lashvkb-boop/fastapi-otel-signoz-demo) and run `python -m unittest discover -s tests -v` before wiring your own ingestion key.
