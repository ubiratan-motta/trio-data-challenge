#!/usr/bin/env bash
# =============================================================================
#  Restore Script — TimescaleDB e PostgreSQL Legado
#  Trio Data Challenge — Desafio 3, Parte A
#
#  Uso:
#    bash desafio-3/backup/restore.sh timescaledb <arquivo.dump>
#    bash desafio-3/backup/restore.sh postgres <arquivo.dump>
#
#  ATENÇÃO: Este script é DESTRUTIVO. Ele apaga e recria o banco de dados.
#  Use apenas em ambiente de recuperação de desastres controlado.
#
#  Procedimento de validação documentado (ver desafio-3/runbook.md):
#    1. Conte as linhas antes do restore
#    2. Execute o restore
#    3. Conte as linhas após o restore
#    4. Compare com o meta arquivo do backup
# =============================================================================

set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
log()   { echo -e "${GREEN}[$(date -u +%T)]${NC} $*"; }
warn()  { echo -e "${YELLOW}[$(date -u +%T)] WARN:${NC} $*"; }
error() { echo -e "${RED}[$(date -u +%T)] ERROR:${NC} $*" >&2; }
die()   { error "$*"; exit 1; }

TARGET="${1:-}"
DUMP_FILE="${2:-}"

[ -z "$TARGET" ]    && { echo "Uso: $0 [timescaledb|postgres] <arquivo.dump>"; exit 1; }
[ -z "$DUMP_FILE" ] && { echo "Uso: $0 $TARGET <arquivo.dump>"; exit 1; }
[ -f "$DUMP_FILE" ] || die "Arquivo de dump não encontrado: $DUMP_FILE"

# ---------------------------------------------------------------------------
#  Restore TimescaleDB
# ---------------------------------------------------------------------------
restore_timescaledb() {
    local dump_file="$1"

    log "=== RESTORE TIMESCALEDB — $(date -u) ==="
    warn "Este processo APAGA os dados atuais do banco trio_transactions!"
    read -p "Confirma? (yes/no): " confirm
    [ "$confirm" = "yes" ] || die "Restore cancelado pelo usuário"

    # 1. Conta linhas antes (para validação pós-restore)
    log "Contando registros atuais (pré-restore)..."
    local pre_count
    pre_count=$(docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d trio_transactions \
        -tAc "SELECT COUNT(*) FROM transactions" 2>/dev/null || echo "N/A")
    log "Transações antes do restore: $pre_count"

    # 2. Copia dump para dentro do container
    log "Copiando dump para o container..."
    docker cp "$dump_file" "trio-timescaledb:/backups/restore_target.dump"

    # 3. Drop e recria o banco
    log "Recriando banco trio_transactions..."
    docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d postgres \
        -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'trio_transactions' AND pid <> pg_backend_pid();" \
        || true

    docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d postgres \
        -c "DROP DATABASE IF EXISTS trio_transactions;" \
        || die "Falha ao dropar banco"

    docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d postgres \
        -c "CREATE DATABASE trio_transactions OWNER ${POSTGRES_USER:-trio};" \
        || die "Falha ao criar banco"

    # 4. Habilita extensão antes do restore (pg_restore não cria extensões automaticamente)
    docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d trio_transactions \
        -c "CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;" \
        || die "Falha ao criar extensão timescaledb"

    # 5. Restore
    log "Executando pg_restore (isso pode levar vários minutos)..."
    local start_ts
    start_ts=$(date +%s)

    docker exec trio-timescaledb pg_restore \
        -U "${POSTGRES_USER:-trio}" \
        -d trio_transactions \
        --no-acl \
        --no-owner \
        --exit-on-error \
        "/backups/restore_target.dump" \
        || die "pg_restore falhou"

    local elapsed=$(( $(date +%s) - start_ts ))
    log "pg_restore concluído em ${elapsed}s"

    # 6. Validação pós-restore
    log "Validando restore..."
    local post_count
    post_count=$(docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d trio_transactions \
        -tAc "SELECT COUNT(*) FROM transactions" 2>/dev/null || echo "N/A")
    log "Transações após restore: $post_count"

    if [ "$pre_count" != "N/A" ] && [ "$post_count" != "N/A" ]; then
        if [ "$pre_count" = "$post_count" ]; then
            log "✓ Contagem idêntica ao pré-restore ($post_count registros)"
        else
            warn "Contagem diferente: antes=$pre_count, depois=$post_count"
        fi
    fi

    # 7. Verifica integridade básica
    log "Verificando integridade dos chunks (hypertable)..."
    docker exec trio-timescaledb psql \
        -U "${POSTGRES_USER:-trio}" -d trio_transactions \
        -c "SELECT COUNT(*) AS num_chunks FROM timescaledb_information.chunks WHERE hypertable_name = 'transactions';" \
        || warn "Não foi possível verificar chunks"

    log "=== Restore TimescaleDB CONCLUÍDO === $(date -u)"
}

# ---------------------------------------------------------------------------
#  Restore PostgreSQL Legado
# ---------------------------------------------------------------------------
restore_postgres_legado() {
    local dump_file="$1"

    log "=== RESTORE PostgreSQL Legado — $(date -u) ==="
    warn "Este processo APAGA os dados atuais do banco trio_legado!"
    read -p "Confirma? (yes/no): " confirm
    [ "$confirm" = "yes" ] || die "Restore cancelado"

    local pre_count
    pre_count=$(docker exec trio-postgres-legado psql \
        -U "${POSTGRES_USER:-trio}" -d trio_legado \
        -tAc "SELECT COUNT(*) FROM institutions" 2>/dev/null || echo "N/A")
    log "Instituições antes do restore: $pre_count"

    docker cp "$dump_file" "trio-postgres-legado:/backups/restore_target.dump"

    docker exec trio-postgres-legado psql \
        -U "${POSTGRES_USER:-trio}" -d postgres \
        -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'trio_legado' AND pid <> pg_backend_pid();" || true

    docker exec trio-postgres-legado psql \
        -U "${POSTGRES_USER:-trio}" -d postgres \
        -c "DROP DATABASE IF EXISTS trio_legado; CREATE DATABASE trio_legado OWNER ${POSTGRES_USER:-trio};" \
        || die "Falha ao recriar banco"

    docker exec trio-postgres-legado pg_restore \
        -U "${POSTGRES_USER:-trio}" \
        -d trio_legado \
        --no-acl \
        --no-owner \
        --exit-on-error \
        "/backups/restore_target.dump" \
        || die "pg_restore do legado falhou"

    local post_count
    post_count=$(docker exec trio-postgres-legado psql \
        -U "${POSTGRES_USER:-trio}" -d trio_legado \
        -tAc "SELECT COUNT(*) FROM institutions" 2>/dev/null || echo "N/A")
    log "Instituições após restore: $post_count"
    log "=== Restore PostgreSQL Legado CONCLUÍDO === $(date -u)"
}

# ---------------------------------------------------------------------------
#  Main
# ---------------------------------------------------------------------------
case "$TARGET" in
    timescaledb)
        restore_timescaledb "$DUMP_FILE"
        ;;
    postgres|postgres-legado)
        restore_postgres_legado "$DUMP_FILE"
        ;;
    *)
        echo "Uso: $0 [timescaledb|postgres] <arquivo.dump>"
        exit 1
        ;;
esac
