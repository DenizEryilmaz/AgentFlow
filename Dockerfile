FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY src ./src

RUN python -m pip install --no-cache-dir --upgrade pip && \
    python -m pip install --no-cache-dir "https://github.com/DenizEryilmaz/GPUFlow/releases/download/v0.3.0/gpuflow-0.3.0-py3-none-any.whl" && \
    python -m pip install --no-cache-dir '.[postgres]'

EXPOSE 14200

CMD ["uvicorn", "agentflow.api.app:app", "--host", "0.0.0.0", "--port", "14200"]
