"""
Métricas Prometheus para o pipeline consumer.
Expõe endpoint /metrics na porta configurada para scraping pelo Grafana.

Métricas disponíveis:
  pipeline_messages_consumed_total     — eventos consumidos do Kafka por tópico
  pipeline_messages_inserted_total     — registros inseridos no ClickHouse por tabela
  pipeline_insert_errors_total         — erros de inserção por tabela
  pipeline_dlq_messages_total          — mensagens enviadas para dead-letter
  pipeline_batch_size_histogram        — distribuição do tamanho dos batches
  pipeline_insert_duration_seconds     — latência de inserção no ClickHouse
  pipeline_consumer_lag                — lag estimado do consumer (offset diff)
  pipeline_last_successful_insert_ts   — timestamp da última inserção bem-sucedida
"""

from prometheus_client import Counter, Gauge, Histogram, start_http_server


def start_metrics_server(port: int = 8000) -> None:
    start_http_server(port)


# Contadores
messages_consumed = Counter(
    "pipeline_messages_consumed_total",
    "Total de mensagens consumidas do Kafka",
    ["topic"],
)

messages_inserted = Counter(
    "pipeline_messages_inserted_total",
    "Total de registros inseridos no ClickHouse",
    ["table"],
)

insert_errors = Counter(
    "pipeline_insert_errors_total",
    "Total de erros ao inserir no ClickHouse",
    ["table"],
)

dlq_messages = Counter(
    "pipeline_dlq_messages_total",
    "Total de mensagens enviadas para dead-letter queue",
    ["topic"],
)

# Histograma de latência de inserção
insert_duration = Histogram(
    "pipeline_insert_duration_seconds",
    "Latência de inserção no ClickHouse por tabela",
    ["table"],
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

# Histograma de tamanho de batch
batch_size_histogram = Histogram(
    "pipeline_batch_size",
    "Distribuição do tamanho dos batches inseridos",
    buckets=[1, 10, 50, 100, 250, 500, 1000, 2500, 5000],
)

# Gauges
consumer_lag = Gauge(
    "pipeline_consumer_lag",
    "Lag estimado do Kafka consumer (mensagens pendentes)",
    ["topic", "partition"],
)

last_successful_insert_ts = Gauge(
    "pipeline_last_successful_insert_timestamp_seconds",
    "Unix timestamp da última inserção bem-sucedida no ClickHouse",
    ["table"],
)
