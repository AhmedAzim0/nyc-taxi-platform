FROM python:3.11-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/producer.py .
COPY data/yellow_2024-01_sample.parquet /app/data/yellow_2024-01_sample.parquet
CMD ["python", "producer.py"]
