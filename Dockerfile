FROM ghcr.io/astral-sh/uv:python3.14-bookworm-slim AS build
WORKDIR /app
COPY --from=kit /pyproject.toml /aiip-kit/
COPY --from=kit /aiip_kit /aiip-kit/aiip_kit
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --no-editable
COPY src ./src
COPY alembic ./alembic
COPY alembic.ini ./

FROM python:3.14-slim
WORKDIR /app
COPY pyproject.toml ./
COPY --from=build /app/.venv ./.venv
COPY --from=build /app/src ./src
COPY --from=build /app/alembic ./alembic
COPY --from=build /app/alembic.ini ./alembic.ini
ENV PATH="/app/.venv/bin:$PATH"
USER 1000:1000
CMD ["python", "-m", "src"]
