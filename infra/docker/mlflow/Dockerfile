# MLflow tracking server + model registry (P08 step 8). Backend store: Postgres database `mlflow`;
# artefacts: SeaweedFS bucket `mlflow-artifacts`, proxied by the server (--serve-artifacts), so
# clients need no S3 credentials. Versions pinned to the workspace lock (mlflow 3.18.0); uv
# installs them (faster, retries flaky downloads better than pip).
FROM python:3.12.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /usr/local/bin/uv
ENV UV_HTTP_TIMEOUT=120 UV_HTTP_RETRIES=10
RUN uv pip install --system --no-cache mlflow==3.18.0 psycopg2-binary==2.9.10 boto3==1.44.11
EXPOSE 5000
