FROM python:3.13-slim

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev || uv sync --no-dev

COPY api ./api
COPY assets ./assets
COPY enrichment ./enrichment
COPY evaluation ./evaluation
COPY examples ./examples
COPY graphrag ./graphrag
COPY ingestion ./ingestion
COPY integrations ./integrations
COPY mcp_server ./mcp_server
COPY ui ./ui
COPY demo ./demo

EXPOSE 8000

CMD ["uv", "run", "uvicorn", "api.app:app", "--host", "0.0.0.0", "--port", "8000"]
