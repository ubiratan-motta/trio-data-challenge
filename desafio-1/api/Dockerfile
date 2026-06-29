FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

ENV CLICKHOUSE_HOST=clickhouse
ENV CLICKHOUSE_HTTP_PORT=8123
ENV CLICKHOUSE_USER=trio
ENV CLICKHOUSE_PASSWORD=trio2024
ENV CLICKHOUSE_DATABASE=trio_analytics

EXPOSE 8080

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
