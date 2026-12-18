FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev

COPY src ./src
COPY scripts/test_login.py scripts/_login_check.py ./scripts/
RUN mkdir -p logs data

CMD ["uv", "run", "--no-sync", "python", "src/main.py"]
