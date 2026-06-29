"""
Transformações de eventos Debezium → registros ClickHouse.

Responsabilidades:
  1. Roteamento: mapeia o tópico Kafka para a tabela ClickHouse de destino
  2. Normalização: converte tipos PostgreSQL → tipos ClickHouse (timestamps, nulls, JSONB)
  3. Enriquecimento: adiciona _updated_at e _deleted para ReplacingMergeTree
  4. Filtragem: eventos de schema change e heartbeat são ignorados

Estrutura do evento Debezium (após ExtractNewRecordState):
  {
    "id": 123,
    "amount": "99.90",
    "created_at": "2024-01-15T10:23:45.123456Z",
    "metadata": "{\"channel\": \"mobile\"}",
    "__op": "c",       -- c=create, u=update, d=delete, r=read (snapshot)
    "__ts_ms": 1705316625000,
    "__table": "transactions",
    "__db": "trio_transactions"
  }
"""

from datetime import datetime, timezone
from typing import Any
import re


# Mapeamento: tópico Kafka → tabela ClickHouse de destino
TOPIC_TO_TABLE: dict[str, str] = {
    "trio.timescaledb.public.transactions":            "transactions",
    "trio.timescaledb.public.accounts":                "accounts",
    "trio.timescaledb.public.reconciliation_events":   "reconciliation_events",
    "trio.legado.public.institutions":                 "institutions",
    "trio.legado.public.users":                        None,   # users não vai pro CH (PII)
    "trio.legado.public.accounts":                     "accounts",
}

# Campos a excluir do payload final (metadados Debezium, não precisamos no CH)
_DEBEZIUM_META_FIELDS = frozenset(["__op", "__ts_ms", "__db", "__table", "__source"])


def topic_to_table(topic: str) -> str | None:
    """Retorna o nome da tabela ClickHouse para o tópico dado, ou None se deve ser ignorado."""
    return TOPIC_TO_TABLE.get(topic)


def is_delete(record: dict) -> bool:
    """Retorna True se o evento representa uma deleção (ou tombstone)."""
    return record.get("__op") == "d" or record.get("__deleted") == "true"


def transform(topic: str, record: dict[str, Any]) -> dict[str, Any] | None:
    """
    Transforma um evento Debezium no formato de linha para o ClickHouse.
    Retorna None se o evento deve ser ignorado (schema change, heartbeat, users).
    """
    table = topic_to_table(topic)
    if table is None:
        return None

    # Remove campos de metadados Debezium
    row = {k: v for k, v in record.items() if k not in _DEBEZIUM_META_FIELDS}

    # Adiciona _updated_at como versão para ReplacingMergeTree
    # Usa __ts_ms do Debezium (timestamp do evento no broker) como versão canônica
    ts_ms = record.get("__ts_ms")
    if ts_ms:
        row["_updated_at"] = datetime.fromtimestamp(
            int(ts_ms) / 1000, tz=timezone.utc
        ).strftime("%Y-%m-%d %H:%M:%S.%f")
    else:
        row["_updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

    # Marca deleções com _deleted=1 (soft delete no ClickHouse)
    row["_deleted"] = 1 if is_delete(record) else 0

    # Normaliza campos específicos por tabela
    _normalize(table, row)

    return row


def _normalize(table: str, row: dict[str, Any]) -> None:
    """Normalização in-place de tipos e valores por tabela."""

    # Timestamps: converte formato Debezium (microseconds epoch ou ISO string) → string ISO
    for ts_field in ("created_at", "updated_at", "settled_at", "reconciled_at",
                     "transaction_time", "opened_at", "closed_at", "onboarded_at",
                     "kyc_approved_at", "effective_from", "effective_until"):
        if ts_field in row and row[ts_field] is not None:
            row[ts_field] = _normalize_timestamp(row[ts_field])

    # JSONB → string (ClickHouse armazena como String)
    if "metadata" in row and isinstance(row["metadata"], dict):
        import json
        row["metadata"] = json.dumps(row["metadata"], ensure_ascii=False)

    # address JSONB no users
    if "address" in row and isinstance(row["address"], dict):
        import json
        row["address"] = json.dumps(row["address"], ensure_ascii=False)

    # Garante que difference é numérico na reconciliation_events
    if table == "reconciliation_events" and "difference" in row:
        if row["difference"] is None:
            expected = float(row.get("amount_expected") or 0)
            received = float(row.get("amount_received") or 0)
            row["difference"] = round(received - expected, 2)

    # Converte booleanos PostgreSQL → UInt8 no ClickHouse
    for bool_field in ("supports_pix", "supports_ted", "supports_boleto", "is_active",
                       "is_sensitive", "require_mfa"):
        if bool_field in row:
            val = row[bool_field]
            if isinstance(val, bool):
                row[bool_field] = 1 if val else 0
            elif isinstance(val, str):
                row[bool_field] = 1 if val.lower() in ("true", "t", "1", "yes") else 0


def _normalize_timestamp(value: Any) -> str | None:
    """Converte valor de timestamp para string ISO 8601 compatível com ClickHouse."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        # Debezium envia timestamps como microseconds desde epoch para campos TIMESTAMPTZ
        dt = datetime.fromtimestamp(value / 1_000_000, tz=timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(value, str):
        # Já em formato ISO — normaliza para o formato do ClickHouse
        value = value.replace("T", " ")
        # Remove o sufixo de timezone preservando o restante do timestamp.
        # (rstrip removeria qualquer '0'/':'/'+' final, corrompendo ex.: '...:00')
        if value.endswith("Z"):
            value = value[:-1]
        else:
            value = re.sub(r"[+-]\d{2}:\d{2}$", "", value)
        return value.strip()[:26]  # trunca para microssegundos máximo
    return str(value)
