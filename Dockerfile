FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    OTEL_SERVICE_NAME=order-checkout-api \
    OTEL_EXPORTER_OTLP_PROTOCOL=http/json \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318

WORKDIR /srv/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# In production you may run with `opentelemetry-instrument uvicorn ...`
# or use the app's native OTLP/HTTP exporter directly against port 4318.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
