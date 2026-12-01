FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

ENV PATH="/app/.venv/bin:$PATH"

COPY warehouse ./warehouse

EXPOSE 8050

CMD ["python", "-m", "warehouse.app", "--host", "0.0.0.0", "--port", "8050"]
