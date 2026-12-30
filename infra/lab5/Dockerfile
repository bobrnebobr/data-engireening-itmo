FROM python:3.14-slim
COPY --from=ghcr.io/astral-sh/uv:0.10.11 /uv /usr/local/bin/uv
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 UV_LINK_MODE=copy POLARS_MAX_THREADS=1 PATH="/app/.venv/bin:$PATH"
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY app/ ./app/
COPY config/skill_aliases.csv ./config/skill_aliases.csv
COPY infra/s3.py ./infra/s3.py
COPY infra/lab5/__init__.py infra/lab5/runner.py ./infra/lab5/
RUN useradd --create-home --uid 10001 appuser
USER 10001:10001
ENTRYPOINT ["python", "-m", "infra.lab5.runner"]
