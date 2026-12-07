FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ libsasl2-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends gcc g++ libsasl2-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY api/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY api /app/api
COPY data /app/data
COPY ml /app/ml
ENV PYTHONPATH=/app/api
EXPOSE 8000
CMD ["uvicorn", "main:app", "--app-dir", "/app/api", "--host", "0.0.0.0", "--port", "8000"]
