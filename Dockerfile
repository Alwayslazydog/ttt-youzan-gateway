FROM python:3.12-slim

ARG PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_INDEX_URL=${PIP_INDEX_URL} \
    PYTHONPATH=/app/src \
    GATEWAY_ROOT=/app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

COPY config/app.yaml ./config/app.yaml
COPY config/branch_profiles.yaml ./config/branch_profiles.yaml
COPY config/routes.yaml ./config/routes.yaml
COPY migrations ./migrations
COPY scripts ./scripts
RUN chmod +x scripts/*.sh

EXPOSE 8070
CMD ["sh", "-c", "python -m uvicorn gateway.app:app --host ${GATEWAY_BIND_HOST:-0.0.0.0} --port ${GATEWAY_INTERNAL_PORT:-8070}"]
