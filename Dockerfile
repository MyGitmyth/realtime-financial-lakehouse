FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir "." && useradd -m -u 10001 appuser
USER appuser
ENTRYPOINT ["realtime-financial-lakehouse"]
