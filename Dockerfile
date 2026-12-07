FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml LICENSE ./
COPY src ./src

RUN python -m pip install --no-cache-dir --upgrade pip && \
    python -m pip install --no-cache-dir "https://github.com/DenizEryilmaz/GPUFlow/releases/download/v0.3.0/gpuflow-0.3.0-py3-none-any.whl" && \
    python -m pip install --no-cache-dir --no-deps . && \
    python -m pip install --no-cache-dir "fastapi>=0.120.0" "uvicorn>=0.34.0" "pydantic>=2.10.0" "pydantic-settings>=2.8.0" "httpx>=0.28.0" "sqlalchemy>=2.0.36" "asyncpg>=0.30.0" "python-multipart>=0.0.9"

EXPOSE 14200

CMD ["uvicorn", "agentflow.api.app:app", "--host", "0.0.0.0", "--port", "14200"]
