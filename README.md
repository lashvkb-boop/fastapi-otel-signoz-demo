# FastAPI + OpenTelemetry + SigNoz Microservice Demo

A production-oriented FastAPI order-processing microservice demonstrating:

1. **W3C TraceContext (`traceparent` / `tracestate`)** extraction, propagation across `async` boundaries and FastAPI `BackgroundTasks`, and response header injection.
2. **Span Links vs. Child Spans** for post-response background work (preventing misleadingly long HTTP spans or orphaned background traces in SigNoz).
3. **Structured JSON logging with `trace_id` and `span_id` correlation** so SigNoz jumps directly from a slow or failing trace to its exact log lines.
4. **OTLP/HTTP JSON (`POST /v1/traces`) export** targeting a SigNoz OpenTelemetry Collector (`http://localhost:4318/v1/traces`) or SigNoz Cloud (`https://ingest.<region>.signoz.cloud:443/v1/traces` with `signoz-ingestion-key`).
5. **Production OTel SDK integration** (`requirements.txt` + `setup_production_otel()` hook) alongside a zero-extra-dependency runtime so you can execute the full unit test suite immediately on Python 3.12 with only `fastapi` and `uvicorn`.

## Quick Start (Local, No Docker Required)

```bash
# 1. Run the automated verification suite
python -m unittest discover -s tests -v

# 2. Run the FastAPI service locally (exports spans to stdout + /debug/spans)
uvicorn app.main:app --reload --port 8000

# 3. Trigger an order with an incoming W3C traceparent and simulated tail latency
curl -i -X POST http://127.0.0.1:8000/orders \
  -H "Content-Type: application/json" \
  -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{"customer_id":"cust_42","sku":"PRO-ANNUAL","quantity":2,"tier":"enterprise","simulate_slow_payment_ms":180}'

# 4. Inspect the exact OTLP/JSON payload generated
curl -s http://127.0.0.1:8000/debug/spans | python -m json.tool
```

## Wiring to SigNoz (Docker Compose)

```bash
# For SigNoz Cloud:
export SIGNOZ_INGESTION_KEY="your-signoz-ingestion-key"
export SIGNOZ_OTLP_ENDPOINT="ingest.us.signoz.cloud:443"

# Start the FastAPI microservice + local OTel Collector forwarding to SigNoz
docker compose up --build
```
