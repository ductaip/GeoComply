# Image for BROKER=redis (producer, scorer workers). Local mode needs no Docker.
FROM python:3.11-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --python-preference only-system
COPY geo_risk ./geo_risk
COPY models ./models
COPY data/stream_sessions.csv ./data/stream_sessions.csv
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
