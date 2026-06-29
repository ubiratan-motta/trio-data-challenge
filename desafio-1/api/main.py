"""
API de volume transacional em tempo real — ClickHouse como backend direto.

Demonstra o ClickHouse servindo uma aplicação além de dashboards:
  - Consultas analíticas de alta frequência sem impactar o banco transacional
  - Respostas em < 100ms mesmo sobre centenas de milhões de linhas
  - Endpoint consumível por painel de operações, regras de negócio ou alertas

Stack: FastAPI + clickhouse-connect (HTTP transport)
"""

import os
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Optional

import clickhouse_connect
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

# ---------------------------------------------------------------------------
#  Configuração — lida de variáveis de ambiente com fallback para dev local
# ---------------------------------------------------------------------------
CH_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CH_USER = os.getenv("CLICKHOUSE_USER", "trio")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "trio2024")
CH_DATABASE = os.getenv("CLICKHOUSE_DATABASE", "trio_analytics")


# ---------------------------------------------------------------------------
#  Ciclo de vida: abre / fecha o cliente junto com a aplicação
# ---------------------------------------------------------------------------
_ch_client = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _ch_client
    _ch_client = clickhouse_connect.get_client(
        host=CH_HOST,
        port=CH_PORT,
        username=CH_USER,
        password=CH_PASSWORD,
        database=CH_DATABASE,
        connect_timeout=5,
        send_receive_timeout=30,
    )
    yield
    _ch_client.close()


app = FastAPI(
    title="Trio Transactions API",
    description="Volume transacional em tempo real via ClickHouse",
    version="1.0.0",
    lifespan=lifespan,
)


def ch():
    if _ch_client is None:
        raise HTTPException(status_code=503, detail="ClickHouse client not ready")
    return _ch_client


# ---------------------------------------------------------------------------
#  GET /health
#  Verifica conectividade com o ClickHouse — usado por load balancer e k8s probe
# ---------------------------------------------------------------------------
@app.get("/health")
def health():
    try:
        ch().query("SELECT 1")
        return {"status": "ok", "clickhouse": "reachable"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))


# ---------------------------------------------------------------------------
#  GET /volume/realtime
#
#  Volume das últimas N horas, agrupado por tipo e status.
#  Caso de uso: painel de operações que atualiza a cada 30s para mostrar
#  se o fluxo de Pix/TED está normal ou se há represamento de erros.
#
#  Query vai direto na tabela transactions (ReplacingMergeTree) — sem JOIN,
#  sem agregação prévia no app, o ClickHouse faz tudo em uma varredura
#  de colunas comprimidas.
# ---------------------------------------------------------------------------
@app.get("/volume/realtime")
def volume_realtime(
    horas: int = Query(default=1, ge=1, le=24, description="Janela em horas (1-24)")
):
    result = ch().query(
        """
        SELECT
            type,
            status,
            count() AS total_transactions,
            sum(amount) AS total_amount,
            avg(amount) AS avg_amount,
            countIf(status = 'settled') AS settled,
            countIf(status = 'failed') AS failed,
            countIf(status = 'pending') AS pending,
            countIf(status = 'reversed') AS reversed,
            round(countIf(status = 'settled') * 100.0 / count(), 2) AS success_rate_pct
        FROM transactions
        FINAL
        WHERE created_at >= now() - INTERVAL {horas:UInt8} HOUR
        GROUP BY type, status
        ORDER BY total_transactions DESC
        """,
        parameters={"horas": horas},
    )

    rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    return {
        "window_hours": horas,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "rows": len(rows),
        "data": rows,
    }


# ---------------------------------------------------------------------------
#  GET /volume/range
#
#  Volume em um intervalo explícito de datas — útil para testes com dados
#  históricos e relatórios ad-hoc. Não depende de now().
# ---------------------------------------------------------------------------
@app.get("/volume/range")
def volume_range(
    start: date = Query(description="Data início (YYYY-MM-DD)"),
    end: date = Query(description="Data fim (YYYY-MM-DD)"),
):
    if end < start:
        raise HTTPException(status_code=400, detail="end deve ser >= start")

    result = ch().query(
        """
        SELECT
            type,
            status,
            count()                                          AS total_transactions,
            round(sum(amount), 2)                            AS total_amount,
            round(avg(amount), 2)                            AS avg_amount,
            round(countIf(status = 'settled') * 100.0 / count(), 2) AS success_rate_pct
        FROM transactions
        FINAL
        WHERE created_at >= {start:Date}
          AND created_at <  {end:Date} + INTERVAL 1 DAY
        GROUP BY type, status
        ORDER BY total_transactions DESC
        """,
        parameters={"start": start, "end": end},
    )

    rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    return {
        "start": str(start),
        "end": str(end),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "rows": len(rows),
        "data": rows,
    }


# ---------------------------------------------------------------------------
#  GET /volume/institution/{institution_code}
#
#  Volume de uma instituição específica nas últimas N horas.
#  Caso de uso: regra de negócio que bloqueia novas transações se a
#  instituição atingiu o limite diário configurado em institution_parameters.
# ---------------------------------------------------------------------------
@app.get("/volume/institution/{institution_code}")
def volume_por_instituicao(
    institution_code: str,
    horas: int = Query(default=24, ge=1, le=168, description="Janela em horas (1-168)"),
):
    result = ch().query(
        """
        SELECT
            source_institution AS institution,
            type,
            count() AS total_transactions,
            sum(amount) AS total_volume,
            countIf(status = 'settled') AS settled,
            countIf(status = 'failed') AS failed,
            round(countIf(status = 'settled') * 100.0 / count(), 2) AS success_rate_pct,
            max(created_at) AS last_transaction_at
        FROM transactions
        FINAL
        WHERE source_institution = {code:String}
          AND created_at >= now() - INTERVAL {horas:UInt8} HOUR
        GROUP BY source_institution, type
        ORDER BY total_transactions DESC
        """,
        parameters={"code": institution_code.upper(), "horas": horas},
    )

    rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"Nenhuma transação encontrada para '{institution_code}' nas últimas {horas}h",
        )

    total_volume = sum(r["total_volume"] for r in rows)

    return {
        "institution_code": institution_code.upper(),
        "window_hours": horas,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_volume": float(total_volume),
        "breakdown": rows,
    }


# ---------------------------------------------------------------------------
#  GET /volume/daily
#
#  Resumo diário dos últimos N dias — lê da Materialized View pré-agregada
#  para resposta ainda mais rápida (dados já consolidados, sem varredura full).
#  Caso de uso: relatório de fechamento do dia para compliance/conciliação.
# ---------------------------------------------------------------------------
@app.get("/volume/daily")
def volume_diario(
    dias: int = Query(default=7, ge=1, le=90, description="Últimos N dias (relativo a hoje)"),
    start: Optional[date] = Query(default=None, description="Data início explícita (substitui 'dias')"),
    end: Optional[date] = Query(default=None, description="Data fim explícita (substitui 'dias')"),
    institution_code: Optional[str] = Query(default=None, description="Filtrar por instituição"),
):
    institution_filter = "AND institution = {code:String}" if institution_code else ""

    if start and end:
        date_filter = "date >= {start:Date} AND date <= {end:Date}"
        params: dict = {"start": start, "end": end}
    else:
        date_filter = "date >= today() - INTERVAL {dias:UInt16} DAY"
        params = {"dias": dias}

    if institution_code:
        params["code"] = institution_code.upper()

    result = ch().query(
        f"""
        SELECT
            date,
            institution,
            type,
            sumMerge(total_amount)  AS total_amount,
            countMerge(txn_count)   AS total_count,
            avgMerge(avg_amount)    AS avg_amount
        FROM mv_daily_institution_summary
        WHERE {date_filter}
          {institution_filter}
        GROUP BY date, institution, type
        ORDER BY date DESC, total_count DESC
        """,
        parameters=params,
    )

    rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    return {
        "days": dias,
        "start": str(start) if start else None,
        "end": str(end) if end else None,
        "institution_filter": institution_code,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "rows": len(rows),
        "data": rows,
    }


# ---------------------------------------------------------------------------
#  GET /anomalies/spike
#
#  Detecta picos de volume anômalos: compara a última hora com a média
#  das 7 horas anteriores. Retorna tipos/instituições acima do threshold.
#  Caso de uso: alimentar uma regra de alerta automático no sistema de
#  monitoramento (webhook, PagerDuty, etc.) — sem passar pelo Grafana.
# ---------------------------------------------------------------------------
@app.get("/anomalies/spike")
def detectar_picos(
    threshold_pct: float = Query(
        default=50.0,
        ge=10.0,
        le=500.0,
        description="% de aumento vs média histórica para considerar anomalia",
    )
):
    result = ch().query(
        """
        WITH
            current AS (
                SELECT type, source_institution, count() AS cnt
                FROM transactions FINAL
                WHERE created_at >= now() - INTERVAL 1 HOUR
                GROUP BY type, source_institution
            ),
            baseline AS (
                SELECT type, source_institution, count() / 7.0 AS avg_cnt
                FROM transactions FINAL
                WHERE created_at >= now() - INTERVAL 8 HOUR
                  AND created_at < now() - INTERVAL 1 HOUR
                GROUP BY type, source_institution
            )
        SELECT
            c.type,
            c.source_institution,
            c.cnt AS last_hour_count,
            round(b.avg_cnt, 1) AS baseline_hourly_avg,
            round((c.cnt - b.avg_cnt) * 100.0 / b.avg_cnt, 1) AS spike_pct
        FROM current c
        JOIN baseline b USING (type, source_institution)
        WHERE c.cnt > b.avg_cnt * (1 + {threshold:Float64} / 100)
        ORDER BY spike_pct DESC
        LIMIT 20
        """,
        parameters={"threshold": threshold_pct},
    )

    rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    return {
        "threshold_pct": threshold_pct,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "anomalies_found": len(rows),
        "data": rows,
    }
