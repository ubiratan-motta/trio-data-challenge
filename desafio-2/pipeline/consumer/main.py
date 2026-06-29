"""
Pipeline Consumer principal — Kafka → ClickHouse
Trio Data Challenge — Desafio 2

Fluxo:
  1. Consome mensagens dos tópicos Debezium via Kafka
  2. Acumula em batch por tabela de destino
  3. Insere no ClickHouse (ReplacingMergeTree — idempotente)
  4. Commit de offsets apenas após inserção bem-sucedida (at-least-once)
  5. Em caso de erro: retry com backoff exponencial → DLQ após max_retries

Garantias:
  • At-least-once delivery: offset só é commitado após insert com sucesso
  • Idempotência: ReplacingMergeTree no ClickHouse garante que re-inserções
    do mesmo registro (mesmo id + _updated_at) resultam em deduplicação automática
  • Mutações: registro com status atualizado chega como novo evento com
    _updated_at mais recente → ClickHouse mantém apenas a versão mais nova no merge
"""

import json
import os
import signal
import sys
import time
from collections import defaultdict
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from clickhouse_client import ClickHouseClient, ClickHouseInsertError
from config import Config
from logging_utils import get_logger
import metrics as m
from transformer import topic_to_table, transform

logger = get_logger(__name__)


class PipelineConsumer:
    """
    Kafka consumer que lê eventos Debezium e os insere no ClickHouse em batches.

    Design decisions:
      - Batches por tabela: acumula registros de tabelas diferentes separadamente
        para inserção eficiente (um INSERT por tabela por batch)
      - Flush por tamanho OU por tempo: evita que dados recentes fiquem presos
        em batch pequeno durante períodos de baixo volume (madrugada)
      - Commit manual após flush: garante que offsets só avançam após persistência
    """

    def __init__(self, config: Config) -> None:
        self._config = config
        self._running = False
        self._ch = ClickHouseClient(
            host=config.clickhouse_host,
            port=config.clickhouse_port,
            user=config.clickhouse_user,
            password=config.clickhouse_password,
            database=config.clickhouse_database,
        )
        self._consumer: Consumer | None = None
        self._dlq_producer: Producer | None = None
        # Buffer: table → list of rows
        self._buffer: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._last_flush = time.monotonic()

    def _build_consumer(self) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": self._config.kafka_bootstrap_servers,
                "group.id": self._config.kafka_group_id,
                "auto.offset.reset": self._config.kafka_auto_offset_reset,
                "enable.auto.commit": False,   # commit manual após flush
                "session.timeout.ms": self._config.kafka_session_timeout_ms,
                "heartbeat.interval.ms": self._config.kafka_heartbeat_interval_ms,
                "max.poll.interval.ms": self._config.kafka_max_poll_interval_ms,
                "max.partition.fetch.bytes": 1_048_576,
            }
        )

    def _build_dlq_producer(self) -> Producer:
        return Producer(
            {
                "bootstrap.servers": self._config.kafka_bootstrap_servers,
                "acks": "all",
                "retries": 3,
            }
        )

    def _send_to_dlq(self, topic: str, key: bytes | None, value: bytes) -> None:
        """Envia mensagem que falhou para o dead-letter queue."""
        dlq_topic = f"{self._config.dlq_topic_prefix}.{topic.replace('.', '_')}"
        if self._dlq_producer:
            self._dlq_producer.produce(dlq_topic, key=key, value=value)
            self._dlq_producer.poll(0)
            m.dlq_messages.labels(topic=topic).inc()
            logger.warning("Mensagem enviada para DLQ", extra={"dlq_topic": dlq_topic})

    def _flush(self, consumer: Consumer) -> None:
        """
        Insere todos os buffers acumulados no ClickHouse e faz commit dos offsets.
        Em caso de erro: retry com backoff. Após max_retries: DLQ.
        """
        if not any(self._buffer.values()):
            self._last_flush = time.monotonic()
            return

        tables_to_flush = {t: rows for t, rows in self._buffer.items() if rows}
        total_rows = sum(len(rows) for rows in tables_to_flush.values())

        m.batch_size_histogram.observe(total_rows)

        for table, rows in tables_to_flush.items():
            self._insert_with_retry(table, rows)
            self._buffer[table] = []

        # Commit apenas após inserção bem-sucedida em todas as tabelas
        consumer.commit(asynchronous=False)
        self._last_flush = time.monotonic()

        logger.info(
            "Batch commitado",
            extra={
                "total_rows": total_rows,
                "tables": list(tables_to_flush.keys()),
            },
        )

    def _insert_with_retry(self, table: str, rows: list[dict[str, Any]]) -> None:
        """Tenta inserir no ClickHouse com retry exponencial."""
        attempt = 0
        while attempt <= self._config.max_retries:
            try:
                self._ch.insert_batch(table, rows)
                return
            except ClickHouseInsertError as exc:
                attempt += 1
                m.insert_errors.labels(table=table).inc()
                if attempt > self._config.max_retries:
                    logger.error(
                        "Falha definitiva ao inserir batch — enviando para DLQ",
                        extra={"table": table, "rows": len(rows), "error": str(exc)},
                    )
                    # Serializa e envia linhas para DLQ individualmente
                    for row in rows:
                        payload = json.dumps(row, default=str).encode()
                        self._send_to_dlq(table, None, payload)
                    return
                wait = min(
                    self._config.retry_backoff_base ** attempt,
                    self._config.retry_backoff_max,
                )
                logger.warning(
                    "Erro ao inserir, tentando novamente",
                    extra={
                        "table": table,
                        "attempt": attempt,
                        "wait_s": round(wait, 1),
                        "error": str(exc),
                    },
                )
                time.sleep(wait)

    def _should_flush(self, buffer_total: int) -> bool:
        """Retorna True se o buffer deve ser esvaziado (por tamanho ou por tempo)."""
        if buffer_total >= self._config.batch_size:
            return True
        elapsed = time.monotonic() - self._last_flush
        return elapsed >= self._config.batch_timeout_seconds

    def _wait_for_clickhouse(self) -> None:
        """Aguarda ClickHouse responder antes de iniciar o consumo."""
        logger.info("Aguardando ClickHouse ficar disponível...")
        for attempt in range(1, 31):
            if self._ch.ping():
                logger.info("ClickHouse disponível")
                return
            logger.info("ClickHouse não disponível", extra={"attempt": attempt})
            time.sleep(3)
        raise RuntimeError("ClickHouse não respondeu após 30 tentativas")

    def start(self) -> None:
        """Inicia o loop de consumo."""
        self._running = True
        self._wait_for_clickhouse()

        m.start_metrics_server(self._config.metrics_port)
        logger.info(
            "Metrics server iniciado",
            extra={"port": self._config.metrics_port},
        )

        self._consumer = self._build_consumer()
        self._dlq_producer = self._build_dlq_producer()

        self._consumer.subscribe(self._config.kafka_topics)
        logger.info(
            "Consumer iniciado",
            extra={"topics": self._config.kafka_topics, "group": self._config.kafka_group_id},
        )

        try:
            while self._running:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    # Timeout sem mensagem — verifica se é hora de fazer flush por tempo
                    buffer_total = sum(len(v) for v in self._buffer.values())
                    if buffer_total > 0 and self._should_flush(buffer_total):
                        self._flush(self._consumer)
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Erro Kafka", extra={"error": str(msg.error())})
                    continue

                topic = msg.topic()
                m.messages_consumed.labels(topic=topic).inc()

                # Deserializa o payload JSON
                try:
                    record: dict = json.loads(msg.value().decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    logger.error(
                        "Payload inválido — enviando para DLQ",
                        extra={"topic": topic, "error": str(exc)},
                    )
                    self._send_to_dlq(topic, msg.key(), msg.value())
                    continue

                # Transforma e acumula no buffer
                table = topic_to_table(topic)
                if table is None:
                    # Tópico ignorado explicitamente (ex: users com PII)
                    continue

                row = transform(topic, record)
                if row is None:
                    continue

                self._buffer[table].append(row)

                # Flush por tamanho
                buffer_total = sum(len(v) for v in self._buffer.values())
                if self._should_flush(buffer_total):
                    self._flush(self._consumer)

        except KeyboardInterrupt:
            logger.info("Interrompido pelo usuário")
        except KafkaException as exc:
            logger.error("Exceção Kafka fatal", extra={"error": str(exc)})
        finally:
            self.stop()

    def stop(self) -> None:
        """Para o consumer graciosamente, fazendo flush do buffer pendente."""
        self._running = False
        if self._consumer:
            buffer_total = sum(len(v) for v in self._buffer.values())
            if buffer_total > 0:
                logger.info("Flush final antes de encerrar", extra={"pending_rows": buffer_total})
                try:
                    self._flush(self._consumer)
                except Exception as exc:
                    logger.error("Erro no flush final", extra={"error": str(exc)})
            self._consumer.close()
        if self._dlq_producer:
            self._dlq_producer.flush(timeout=10)
        logger.info("Consumer encerrado")


def main() -> None:
    config = Config.from_env()
    log_level = config.log_level
    # Reconfigura o logger raiz com o nível do env
    get_logger("root", log_level)

    consumer = PipelineConsumer(config)

    def _handle_signal(signum, _frame):
        logger.info("Sinal recebido, encerrando...", extra={"signal": signum})
        consumer.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    consumer.start()


if __name__ == "__main__":
    main()
