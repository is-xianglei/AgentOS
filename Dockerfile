FROM ghcr.io/astral-sh/uv:0.11.7-python3.14-trixie-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 nodejs tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 agentos \
    && install -d -o agentos -g agentos /tmp/agentos-sandboxes

# host 驱动的命令助手只在系统 PATH 中查找 python3 和 JS Skill 使用的 node。
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    UV_PROJECT_ENVIRONMENT=/usr/local UV_LINK_MODE=copy \
    uv sync --locked --no-dev --no-install-project

COPY . .
USER agentos
EXPOSE 8000
CMD ["python", "main.py"]
