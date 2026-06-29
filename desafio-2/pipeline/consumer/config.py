"""
Configuração do consumer — lê todas as variáveis de ambiente necessárias.
Centraliza validação e defaults para evitar Magic Strings espalhadas pelo código.
"""

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Config:
    # Kafka
    kafka_bootstrap_servers: str
    kafka_group_id: str
    kafka_topics: list[str]
    kafka_auto_offset_reset: str = "earliest"
    kafka_session_timeout_ms: int = 30_000
    kafka_heartbeat_interval_ms: int = 10_000
    kafka_max_poll_interval_ms: int = 300_000
    kafka_max_poll_records: int = 500

    # ClickHouse
    clickhouse_host: str = "clickhouse"
    clickhouse_port: int = 8123
    clickhouse_user: str = "trio"
    clickhouse_password: str = "trio2024"
    clickhouse_database: str = "trio_analytics"
    clickhouse_connect_timeout: int = 5
    clickhouse_send_receive_timeout: int = 30

    # Pipeline
    batch_size: int = 500
    batch_timeout_seconds: float = 5.0
    max_retries: int = 5
    retry_backoff_base: float = 1.5
    retry_backoff_max: float = 60.0

    # Dead-letter queue
    dlq_topic_prefix: str = "trio.dlq"

    # Observabilidade
    metrics_port: int = 8000
    log_level: str = "INFO"

    # Estado
    state_dir: str = "/app/state"

    @classmethod
    def from_env(cls) -> "Config":
        topics_raw = os.environ.get(
            "KAFKA_TOPICS",
            "trio.timescaledb.public.transactions,"
            "trio.timescaledb.public.accounts,"
            "trio.timescaledb.public.reconciliation_events,"
            "trio.legado.public.institutions,"
            "trio.legado.public.users,"
            "trio.legado.public.accounts",
        )
        return cls(
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_group_id=os.environ.get("KAFKA_GROUP_ID", "trio-clickhouse-consumer"),
            kafka_topics=[t.strip() for t in topics_raw.split(",") if t.strip()],
            clickhouse_host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
            clickhouse_port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
            clickhouse_user=os.environ.get("CLICKHOUSE_USER", "trio"),
            clickhouse_password=os.environ.get("CLICKHOUSE_PASSWORD", "trio2024"),
            clickhouse_database=os.environ.get("CLICKHOUSE_DATABASE", "trio_analytics"),
            batch_size=int(os.environ.get("BATCH_SIZE", "500")),
            batch_timeout_seconds=float(os.environ.get("BATCH_TIMEOUT_SECONDS", "5")),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
        )
