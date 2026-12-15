FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir .

COPY config/app.yaml ./config/app.yaml
COPY config/branch_profiles.yaml ./config/branch_profiles.yaml
COPY config/routes.yaml ./config/routes.yaml
COPY migrations ./migrations
COPY scripts ./scripts

EXPOSE 8070
CMD ["sh", "-c", "python -m uvicorn gateway.app:app --host 127.0.0.1 --port ${GATEWAY_PORT:-8070}"]
