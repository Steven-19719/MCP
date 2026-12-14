# Apache Kafka MCP server image.
#
# Build (from apacheKafka/):
#   docker build --platform linux/amd64 -t kafka-mcp:0.1.0 .
#
# Runtime inputs (none are baked into the image):
#   * configuration   -> env vars / --env-file .env (see .env.example)
#   * SSH key + known_hosts -> mounted read-only at /home/app/.ssh
#   * logs            -> /app/logs (mount a volume to keep them)

FROM python:3.12-slim

# Python runtime hygiene: no .pyc files, unbuffered stderr logging.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies first so code changes don't invalidate this layer.
# confluent-kafka and paramiko ship manylinux wheels for amd64: no compiler needed.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY kafka_mcp/ ./kafka_mcp/

# Non-root user. Its home holds the mounted SSH material (paramiko reads
# ~/.ssh/known_hosts for strict host key checking).
RUN useradd --create-home --uid 10001 app \
    && mkdir -p /app/logs /app/secrets /home/app/.ssh \
    && chown -R app:app /app/logs /app/secrets /home/app/.ssh \
    && chmod 700 /app/secrets
USER app

# Container defaults: HTTP transport on all interfaces inside the container.
# Logs go to the rotating file in /app/logs and to stderr (docker logs).
ENV KAFKA_MCP_TRANSPORT=http \
    KAFKA_MCP_HTTP_HOST=0.0.0.0 \
    KAFKA_MCP_HTTP_PORT=8000 \
    KAFKA_MCP_LOG_DIR=/app/logs \
    KAFKA_MCP_SSH_KEY_PATH=/home/app/.ssh/id_rsa

VOLUME ["/app/logs"]
EXPOSE 8000

# Healthy when the HTTP listener accepts TCP connections.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import os,socket; socket.create_connection(('127.0.0.1', int(os.environ.get('KAFKA_MCP_HTTP_PORT','8000'))), 3)" || exit 1

ENTRYPOINT ["python", "-m", "kafka_mcp"]
