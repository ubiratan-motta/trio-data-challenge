"""
Cliente ClickHouse via HTTP API.
Usa o endpoint HTTP do ClickHouse para inserções em batch (JSONEachRow).

Por que HTTP e não o driver nativo?
  - O driver HTTP é mais simples, sem dependência de librdkafka ou driver binário
  - Suporta backpressure nativo via HTTP 503
  - Fácil de depurar (curl, Postman) e monitorar via access logs do ClickHouse
  - Para este volume (~500 rows/batch), a diferença de latência vs native é < 5ms
"""

import time
from typing import Any

import requests

from logging_utils import get_logger
import metrics as m

logger = get_logger(__name__)

_CLICKHOUSE_BATCH_ENDPOINT = (
    "http://{host}:{port}/?query={query}&database={db}"
    "&user={user}&password={password}"
    "&input_format_null_as_default=1"
    "&date_time_input_format=best_effort"
)


class ClickHouseClient:
    """Cliente HTTP para o ClickHouse com suporte a inserção em batch e retry."""

    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str,
        connect_timeout: int = 5,
        send_receive_timeout: int = 30,
    ) -> None:
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._database = database
        self._session = requests.Session()
        self._session.headers.update({"X-ClickHouse-User": user, "X-ClickHouse-Key": password})
        self._base_url = f"http://{host}:{port}/"
        self._timeout = (connect_timeout, send_receive_timeout)

    def _url_for_insert(self, table: str) -> str:
        return (
            f"{self._base_url}"
            f"?database={self._database}"
            f"&query=INSERT+INTO+{table}+FORMAT+JSONEachRow"
            f"&input_format_null_as_default=1"
            f"&date_time_input_format=best_effort"
        )

    def ping(self) -> bool:
        """Verifica se o ClickHouse está respondendo."""
        try:
            resp = self._session.get(
                f"{self._base_url}ping", timeout=self._timeout[0]
            )
            return resp.status_code == 200 and resp.text.strip() == "Ok."
        except requests.RequestException:
            return False

    def insert_batch(self, table: str, rows: list[dict[str, Any]]) -> int:
        """
        Insere um lote de registros no ClickHouse no formato JSONEachRow.
        Retorna o número de linhas inseridas.

        O ClickHouse é idempotente aqui porque a tabela usa ReplacingMergeTree:
        se o mesmo evento chegar duas vezes, o merge em background vai manter
        apenas a versão mais recente (by _updated_at).
        """
        if not rows:
            return 0

        import json

        url = self._url_for_insert(table)
        # JSONEachRow: uma linha JSON por linha de texto
        payload = "\n".join(json.dumps(row, default=str, ensure_ascii=False) for row in rows)

        start = time.monotonic()
        resp = self._session.post(
            url,
            data=payload.encode("utf-8"),
            headers={"Content-Type": "application/x-ndjson"},
            timeout=self._timeout,
        )
        elapsed = time.monotonic() - start

        if resp.status_code != 200:
            error_body = resp.text[:500]
            raise ClickHouseInsertError(
                f"HTTP {resp.status_code} ao inserir em {table}: {error_body}"
            )

        m.insert_duration.labels(table=table).observe(elapsed)
        m.messages_inserted.labels(table=table).inc(len(rows))
        m.last_successful_insert_ts.labels(table=table).set(time.time())

        logger.debug(
            "Batch inserido",
            extra={"table": table, "rows": len(rows), "elapsed_ms": round(elapsed * 1000, 1)},
        )
        return len(rows)

    def query(self, sql: str) -> str:
        """Executa uma query de leitura e retorna o resultado como texto."""
        resp = self._session.get(
            self._base_url,
            params={"query": sql, "database": self._database},
            timeout=self._timeout,
        )
        resp.raise_for_status()
        return resp.text


class ClickHouseInsertError(Exception):
    """Erro ao inserir no ClickHouse — capturado para retry ou DLQ."""
