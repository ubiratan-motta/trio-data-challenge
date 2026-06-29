#!/usr/bin/env python3
"""
Geração de dados sintéticos para o ambiente Trio Data Challenge.

Gera transações financeiras com distribuição realista do mercado Pix brasileiro:
  - Tipos: Pix (65%), TED (15%), Boleto (12%), Cartão (8%)
  - Status: settled (78%), pending (12%), failed (7%), reversed (3%)
  - Picos em dias úteis e nos horários 9-12h / 14-17h
  - Janelas de liquidação realistas por tipo de pagamento
  - Valores com distribuição log-normal (maioria < R$500, cauda longa)

Uso:
    python generate_data.py [--rows N] [--batch-size N] [--start YYYY-MM-DD] [--end YYYY-MM-DD]

    # Ambiente 8GB (default)
    python generate_data.py --rows 500000

    # Demonstração completa (máquina com 16GB+)
    python generate_data.py --rows 2000000

    # Via variáveis de ambiente (.env)
    SEED_ROWS=1000000 python generate_data.py
"""

import argparse
import json
import math
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from tqdm import tqdm

load_dotenv()

# ---------------------------------------------------------------------------
#  Constantes de distribuição do mercado brasileiro de pagamentos (2024)
# ---------------------------------------------------------------------------

# ISPB codes de instituições financeiras — espelha o seed do PostgreSQL legado
INSTITUTIONS = [
    "00000000",  # Banco do Brasil
    "60746948",  # Bradesco
    "60701190",  # Itaú
    "90400888",  # Santander
    "33172537",  # Caixa
    "18236120",  # Nubank
    "13140088",  # Inter
    "10573521",  # PagBank
    "32997490",  # PixForce
    "26264220",  # Neon
    "21018182",  # BV
    "07679404",  # BTG
    "58616418",  # XP
    "00795423",  # BRB
    "04902979",  # BASA
    "71027866",  # Crefisa
    "65303001",  # Rendimento
    "92894922",  # Original
    "68900810",  # Trio
    "00360305",  # BNB
]

# Pesos de cada tipo de pagamento (somatório = 100)
TXN_TYPE_WEIGHTS = [
    ("pix",    65),
    ("ted",    15),
    ("boleto", 12),
    ("card",    8),
]

# Status e seus pesos por tipo de transação
# Boleto tem taxa de falha maior; TED tem mais reversões por erro de dados
TXN_STATUS_BY_TYPE = {
    "pix":    [("settled", 81), ("pending", 11), ("failed",  6), ("reversed", 2)],
    "ted":    [("settled", 75), ("pending", 10), ("failed",  8), ("reversed", 7)],
    "boleto": [("settled", 68), ("pending", 18), ("failed", 12), ("reversed", 2)],
    "card":   [("settled", 83), ("pending",  9), ("failed",  6), ("reversed", 2)],
}

# Janelas de liquidação (settled_at - created_at) em segundos — por tipo
# Pix: quase imediato | TED: até 4h | Boleto: D+1 ou D+2 | Cartão: D+2 a D+5
SETTLEMENT_WINDOWS = {
    "pix":    (2,     90),        # 2s – 90s
    "ted":    (1800,  14400),     # 30min – 4h
    "boleto": (43200, 172800),    # 12h – 48h
    "card":   (86400, 432000),    # 1d – 5d
}

# Distribuição de valores por tipo (parâmetros log-normal em R$)
# mu e sigma do log(amount) → média e desvio da distribuição log-normal
AMOUNT_PARAMS = {
    "pix":    (5.0, 1.8),   # Mediana ~R$148, concentrado abaixo de R$1000
    "ted":    (7.2, 1.5),   # Mediana ~R$1330, típico de grandes transferências
    "boleto": (5.5, 1.4),   # Mediana ~R$245, típico de contas e boletos
    "card":   (4.8, 1.3),   # Mediana ~R$121, consumo no cartão
}

# Peso de cada hora do dia (distribuição de tráfego intraday)
# Baseado em dados públicos do Banco Central sobre volume Pix
HOURLY_WEIGHTS = [
    0.3, 0.2, 0.1, 0.1, 0.1, 0.2,   # 00-05h (madrugada — muito baixo)
    0.4, 0.8, 1.5, 2.5, 3.0, 3.2,   # 06-11h (manhã — pico crescente)
    3.0, 2.0, 2.8, 3.0, 2.5, 2.0,   # 12-17h (tarde — pico 14-15h)
    2.2, 2.5, 2.0, 1.5, 1.0, 0.6,   # 18-23h (noite — reduz gradualmente)
]

# Multiplicadores por dia da semana (segunda=0 ... domingo=6)
WEEKDAY_MULTIPLIERS = [1.1, 1.2, 1.1, 1.0, 0.9, 0.5, 0.2]


# ---------------------------------------------------------------------------
#  Geradores de dados sintéticos
# ---------------------------------------------------------------------------

def weighted_choice(choices: list[tuple]) -> str:
    """Seleciona um item com base em pesos (lista de (valor, peso))."""
    values, weights = zip(*choices)
    total = sum(weights)
    r = random.uniform(0, total)
    cumulative = 0
    for value, weight in zip(values, weights):
        cumulative += weight
        if r <= cumulative:
            return value
    return values[-1]


def generate_amount(txn_type: str) -> float:
    """Gera valor de transação com distribuição log-normal por tipo."""
    mu, sigma = AMOUNT_PARAMS[txn_type]
    amount = math.exp(random.gauss(mu, sigma))
    # Limita entre R$0,50 e R$500.000 (limites operacionais)
    amount = max(0.50, min(500_000.0, amount))
    return round(amount, 2)


def generate_timestamp(start: datetime, end: datetime) -> datetime:
    """
    Gera timestamp com distribuição realista de volume intraday.
    Dias úteis têm mais volume; picos de manhã (9-11h) e tarde (14-16h).
    """
    total_seconds = int((end - start).total_seconds())

    # Rejeitamos e resortamos até cair em um horário com probabilidade aceita
    max_attempts = 100
    for _ in range(max_attempts):
        offset = random.randint(0, total_seconds)
        candidate = start + timedelta(seconds=offset)

        weekday = candidate.weekday()
        hour = candidate.hour

        weekday_prob = WEEKDAY_MULTIPLIERS[weekday] / max(WEEKDAY_MULTIPLIERS)
        hourly_prob = HOURLY_WEIGHTS[hour] / max(HOURLY_WEIGHTS)

        combined_prob = weekday_prob * hourly_prob
        if random.random() < combined_prob:
            return candidate

    # Fallback: timestamp uniforme (não deve ocorrer na prática)
    offset = random.randint(0, total_seconds)
    return start + timedelta(seconds=offset)


def generate_settled_at(created_at: datetime, txn_type: str, status: str) -> datetime | None:
    """Calcula settled_at baseado no tipo de transação e janela de liquidação."""
    if status != "settled":
        return None

    min_seconds, max_seconds = SETTLEMENT_WINDOWS[txn_type]
    delta = random.randint(min_seconds, max_seconds)

    # Boleto e TED não liquidam nos finais de semana/feriados
    settled = created_at + timedelta(seconds=delta)
    if txn_type in ("ted", "boleto"):
        # Se cair no fim de semana, avança para segunda
        while settled.weekday() >= 5:
            settled += timedelta(days=1)

    return settled


def generate_metadata(txn_type: str, status: str) -> dict:
    """Gera metadata JSONB com campos relevantes por tipo de transação."""
    base = {
        "channel": random.choice(["mobile", "web", "api", "pos"]),
        "ip_country": "BR",
        "processing_node": f"node-{random.randint(1, 8):02d}",
    }

    if txn_type == "pix":
        base["pix_end_to_end_id"] = f"E{random.randint(10**20, 10**21 - 1)}"
        base["pix_key_type"] = random.choice(["cpf", "cnpj", "email", "phone", "evp"])
        if status == "failed":
            base["error_code"] = random.choice(["AB09", "AB11", "DS04", "DS0G"])
            base["error_reason"] = "Transação rejeitada pela instituição destino"
    elif txn_type == "ted":
        base["doc_number"] = str(random.randint(10**9, 10**10 - 1))
        base["compe_code"] = str(random.randint(1, 999)).zfill(3)
    elif txn_type == "boleto":
        base["barcode"] = f"{random.randint(10**9, 10**10 - 1)}{random.randint(10**9, 10**10 - 1)}"
        base["due_date"] = (datetime.now() + timedelta(days=random.randint(1, 30))).strftime("%Y-%m-%d")
    elif txn_type == "card":
        base["card_brand"] = random.choice(["visa", "mastercard", "elo", "hipercard"])
        base["installments"] = random.choices([1, 2, 3, 6, 12], weights=[50, 15, 15, 10, 10])[0]
        base["merchant_category"] = random.choice(["5411", "5812", "7372", "4121", "5999"])

    return base


def institution_pair() -> tuple[str, str]:
    """Retorna par (source_institution, destination_institution) distintos."""
    source = random.choice(INSTITUTIONS)
    dest = random.choice(INSTITUTIONS)
    while dest == source:
        dest = random.choice(INSTITUTIONS)
    return source, dest


# ---------------------------------------------------------------------------
#  Geração de contas
# ---------------------------------------------------------------------------

def generate_accounts(n_accounts: int = 10_000) -> list[dict]:
    """Gera registros de contas para popular a tabela accounts."""
    account_types = ["checking", "savings", "payment"]
    statuses = ["active"] * 85 + ["inactive"] * 10 + ["blocked"] * 5
    records = []
    for i in range(1, n_accounts + 1):
        institution = random.choice(INSTITUTIONS)
        records.append({
            "account_number": str(random.randint(10**6, 10**7 - 1)),
            "institution_code": institution,
            "holder_document": str(random.randint(10**10, 10**11 - 1)),  # CPF simplificado
            "holder_name": f"Titular {i:06d}",
            "account_type": random.choice(account_types),
            "status": random.choice(statuses),
            "created_at": datetime.now(timezone.utc) - timedelta(days=random.randint(30, 1000)),
        })
    return records


# ---------------------------------------------------------------------------
#  Geração de transações (batch streaming)
# ---------------------------------------------------------------------------

def transactions_iter(
    n_rows: int,
    batch_size: int,
    start_dt: datetime,
    end_dt: datetime,
    n_accounts: int,
) -> Iterator[list[dict]]:
    """
    Gera lotes de transações como iterador para evitar uso excessivo de memória.
    Cada chamada yield retorna uma lista de `batch_size` registros.
    """
    types_flat = []
    for txn_type, weight in TXN_TYPE_WEIGHTS:
        types_flat.extend([txn_type] * weight)

    generated = 0
    batch = []

    while generated < n_rows:
        txn_type = random.choice(types_flat)
        status = weighted_choice(TXN_STATUS_BY_TYPE[txn_type])
        created_at = generate_timestamp(start_dt, end_dt)
        settled_at = generate_settled_at(created_at, txn_type, status)
        source_inst, dest_inst = institution_pair()
        amount = generate_amount(txn_type)

        batch.append({
            "source_account_id":       random.randint(1, n_accounts) if random.random() > 0.1 else None,
            "destination_account_id":  random.randint(1, n_accounts) if random.random() > 0.1 else None,
            "amount":                  amount,
            "currency":                "BRL",
            "status":                  status,
            "type":                    txn_type,
            "source_institution":      source_inst,
            "destination_institution": dest_inst,
            "created_at":              created_at,
            "settled_at":              settled_at,
            "metadata":                json.dumps(generate_metadata(txn_type, status)),
        })
        generated += 1

        if len(batch) >= batch_size:
            yield batch
            batch = []

    if batch:
        yield batch


def generate_reconciliation_events(conn, n_events: int = 50_000) -> None:
    """
    Gera eventos de reconciliação para transações existentes.
    Busca transações settled e cria eventos com divergências realistas.
    """
    print(f"\n  Gerando {n_events:,} eventos de reconciliação...")
    with conn.cursor() as cur:
        # Amostra de transações settled para gerar reconciliação
        cur.execute(
            """
            SELECT id, created_at, amount
            FROM transactions
            WHERE status IN ('settled', 'failed')
            ORDER BY random()
            LIMIT %s
            """,
            (n_events,),
        )
        rows = cur.fetchall()

    if not rows:
        print("  Nenhuma transação encontrada para reconciliação — pulando.")
        return

    event_types = ["match"] * 70 + ["mismatch"] * 15 + ["missing"] * 10 + ["partial"] * 5
    records = []
    for txn_id, txn_time, amount in rows:
        event_type = random.choice(event_types)
        if event_type == "match":
            amount_received = amount
        elif event_type == "mismatch":
            # Divergência de centavos a alguns reais (erro de arredondamento / taxa)
            delta = round(random.uniform(-5.0, 5.0), 2)
            amount_received = max(0.01, float(amount) + delta)
        elif event_type == "missing":
            amount_received = 0.00
        else:  # partial
            amount_received = round(float(amount) * random.uniform(0.85, 0.99), 2)

        records.append((
            txn_id,
            txn_time,
            event_type,
            f"EXT-{random.randint(10**8, 10**9 - 1)}",
            float(amount),
            amount_received,
            datetime.now(timezone.utc) - timedelta(minutes=random.randint(1, 1440)),
            None,
        ))

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO reconciliation_events
                (transaction_id, transaction_time, event_type, external_reference,
                 amount_expected, amount_received, reconciled_at, notes)
            VALUES %s
            """,
            records,
            template="(%s, %s, %s, %s, %s, %s, %s, %s)",
            page_size=1000,
        )
    conn.commit()
    print(f"  ✓ {len(records):,} eventos de reconciliação inseridos")


# ---------------------------------------------------------------------------
#  Conexão e inserção
# ---------------------------------------------------------------------------

def get_connection(host: str, port: int, dbname: str, user: str, password: str):
    """Cria e retorna conexão psycopg2."""
    return psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=30,
    )


def wait_for_db(host: str, port: int, dbname: str, user: str, password: str, max_attempts: int = 30):
    """Aguarda o banco ficar disponível (útil quando rodando logo após docker-compose up)."""
    for attempt in range(1, max_attempts + 1):
        try:
            conn = get_connection(host, port, dbname, user, password)
            conn.close()
            return
        except psycopg2.OperationalError:
            print(f"  Aguardando TimescaleDB... tentativa {attempt}/{max_attempts}")
            time.sleep(2)
    raise RuntimeError(f"Não foi possível conectar ao banco após {max_attempts} tentativas")


def insert_accounts(conn, accounts: list[dict]) -> None:
    """Insere contas em lote usando execute_values com ON CONFLICT DO NOTHING."""
    from psycopg2.extras import execute_values

    records = [
        (
            a["account_number"],
            a["institution_code"],
            a["holder_document"],
            a["holder_name"],
            a["account_type"],
            a["status"],
            a["created_at"].isoformat(),
        )
        for a in accounts
    ]

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO accounts (account_number, institution_code, holder_document,
                                  holder_name, account_type, status, created_at)
            VALUES %s
            ON CONFLICT (account_number, institution_code) DO NOTHING
            """,
            records,
            page_size=500,
        )
    conn.commit()


def insert_transactions_batch(conn, batch: list[dict]) -> None:
    """Insere lote de transações via execute_values."""
    records = [
        (
            r["source_account_id"],
            r["destination_account_id"],
            r["amount"],
            r["currency"],
            r["status"],
            r["type"],
            r["source_institution"],
            r["destination_institution"],
            r["created_at"],
            r["settled_at"],
            r["metadata"],
        )
        for r in batch
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO transactions
                (source_account_id, destination_account_id, amount, currency,
                 status, type, source_institution, destination_institution,
                 created_at, settled_at, metadata)
            VALUES %s
            """,
            records,
            template=(
                "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)"
            ),
            page_size=500,
        )
    conn.commit()


# ---------------------------------------------------------------------------
#  Entry point
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera dados sintéticos de transações financeiras para o Trio Data Challenge",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=int(os.getenv("SEED_ROWS", "500000")),
        help="Número de transações a gerar (default: 500000 para 8GB RAM)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=2000,
        help="Tamanho do lote para inserção no banco (default: 2000)",
    )
    parser.add_argument(
        "--start",
        default=os.getenv("SEED_START_DATE", "2024-01-01"),
        help="Data início no formato YYYY-MM-DD (default: 2024-01-01)",
    )
    parser.add_argument(
        "--end",
        default=os.getenv("SEED_END_DATE", "2024-12-31"),
        help="Data fim no formato YYYY-MM-DD (default: 2024-12-31)",
    )
    parser.add_argument(
        "--accounts",
        type=int,
        default=10_000,
        help="Número de contas de referência a gerar (default: 10000)",
    )
    parser.add_argument(
        "--host",
        default=os.getenv("TIMESCALEDB_HOST", "localhost"),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("TIMESCALEDB_PORT", "5432")),
    )
    parser.add_argument(
        "--dbname",
        default=os.getenv("TIMESCALEDB_DB", "trio_transactions"),
    )
    parser.add_argument(
        "--user",
        default=os.getenv("POSTGRES_USER", "trio"),
    )
    parser.add_argument(
        "--password",
        default=os.getenv("POSTGRES_PASSWORD", "trio2024"),
    )
    parser.add_argument(
        "--skip-accounts",
        action="store_true",
        help="Pula a geração de contas (útil para re-runs)",
    )
    parser.add_argument(
        "--skip-reconciliation",
        action="store_true",
        help="Pula a geração de eventos de reconciliação",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Semente para reprodutibilidade (default: 42)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    random.seed(args.seed)

    start_dt = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
    end_dt = datetime.fromisoformat(args.end).replace(
        hour=23, minute=59, second=59, tzinfo=timezone.utc
    )

    print("=" * 60)
    print("  Trio Data Challenge — Seed de Dados Sintéticos")
    print("=" * 60)
    print(f"  Transações a gerar : {args.rows:>12,}")
    print(f"  Período            : {args.start} → {args.end}")
    print(f"  Contas             : {args.accounts:>12,}")
    print(f"  Batch size         : {args.batch_size:>12,}")
    print(f"  Banco              : {args.host}:{args.port}/{args.dbname}")
    print("=" * 60)

    print("\n  Aguardando banco de dados...")
    wait_for_db(args.host, args.port, args.dbname, args.user, args.password)

    conn = get_connection(args.host, args.port, args.dbname, args.user, args.password)
    conn.autocommit = False

    try:
        # ------------------------------------------------------------------
        #  1. Contas de referência
        # ------------------------------------------------------------------
        if not args.skip_accounts:
            print(f"\n  Gerando {args.accounts:,} contas...")
            accounts = generate_accounts(args.accounts)
            insert_accounts(conn, accounts)
            print(f"  ✓ {args.accounts:,} contas inseridas")
        else:
            print("\n  Contas: ignorado (--skip-accounts)")

        # ------------------------------------------------------------------
        #  2. Transações
        # ------------------------------------------------------------------
        print(f"\n  Gerando {args.rows:,} transações...")
        t_start = time.time()
        total_inserted = 0
        n_batches = math.ceil(args.rows / args.batch_size)

        with tqdm(total=args.rows, unit="txn", unit_scale=True, ncols=80) as pbar:
            for batch in transactions_iter(
                args.rows,
                args.batch_size,
                start_dt,
                end_dt,
                args.accounts,
            ):
                insert_transactions_batch(conn, batch)
                total_inserted += len(batch)
                pbar.update(len(batch))

        elapsed = time.time() - t_start
        throughput = total_inserted / elapsed if elapsed > 0 else 0
        print(f"\n  ✓ {total_inserted:,} transações inseridas em {elapsed:.1f}s ({throughput:,.0f} tx/s)")

        # ------------------------------------------------------------------
        #  3. Eventos de reconciliação
        # ------------------------------------------------------------------
        if not args.skip_reconciliation:
            n_recon = min(50_000, total_inserted // 10)
            generate_reconciliation_events(conn, n_recon)
        else:
            print("\n  Reconciliação: ignorado (--skip-reconciliation)")

        # ------------------------------------------------------------------
        #  4. Atualiza estatísticas
        # ------------------------------------------------------------------
        print("\n  Atualizando estatísticas (ANALYZE)...")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("ANALYZE accounts")
            cur.execute("ANALYZE transactions")
            cur.execute("ANALYZE reconciliation_events")
        print("  ✓ ANALYZE concluído")

        print("\n" + "=" * 60)
        print("  Seed concluído com sucesso!")
        print("=" * 60)

    except Exception as exc:
        conn.rollback()
        print(f"\n  ERRO: {exc}", file=sys.stderr)
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
