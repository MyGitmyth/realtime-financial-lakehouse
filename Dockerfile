FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir ".[api]" && useradd -m -u 10001 appuser
RUN mkdir -p /app/.cache && chown -R appuser:appuser /app/.cache
USER appuser
ENTRYPOINT ["realtime-financial-lakehouse"]
