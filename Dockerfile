# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=8080

WORKDIR /app

# Dependencies first so application edits do not invalidate the layer cache.
COPY pyproject.toml README.md ./
COPY sentinel ./sentinel
RUN pip install --no-cache-dir ".[cloud]"

COPY web ./web
COPY scripts ./scripts

# Cloud Run sends SIGTERM on eviction. The audit engine checkpoints after every
# table, so an evicted instance resumes rather than restarting.
EXPOSE 8080
CMD ["python", "-m", "sentinel.api"]
