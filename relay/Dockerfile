FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PORT=8080

WORKDIR /app

RUN pip install --no-cache-dir fastapi uvicorn[standard] websockets

COPY src/aidars/__init__.py /app/src/aidars/__init__.py
COPY src/aidars/relay /app/src/aidars/relay

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3)" || exit 1

CMD ["python", "-m", "aidars.relay.server", "--host", "0.0.0.0", "--port", "8080"]
