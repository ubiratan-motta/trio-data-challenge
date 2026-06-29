#!/usr/bin/env bash
# =============================================================================
#  Backup Script — TimescaleDB, PostgreSQL Legado e ClickHouse
#  Trio Data Challenge — Desafio 3, Parte A
#
#  Uso:
#    bash desafio-3/backup/backup.sh [timescaledb|postgres|clickhouse|all]
#
#  Tipo de backup por banco:
#    TimescaleDB   → lógico (pg_dump), full diário + incremental via WAL
#    PostgreSQL    → lógico (pg_dump), full diário
#    ClickHouse    → lógico (clickhouse-backup ou BACKUP TABLE ... TO Disk)
#
#  Estratégia AWS (produção):
#    - Dumps enviados para S3 com lifecycle policy (30d Standard → 90d IA → glacier)
#    - Cross-region replication para a região de DR
#    - RDS/Timescale Cloud: snapshots automáticos + PITR
#    - CloudWatch alarme em s3:PutObject failure → SNS → PagerDuty
# =============================================================================

set -euo pipefail

TIMESTAMP=$(date -u +"%Y%m%d_%H%M%S")
BACKUP_DIR="${BACKUP_DIR:-/tmp/trio_backups}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-7}"

# Cores para output
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

log()     { echo -e "${GREEN}[$(date -u +%T)]${NC} $*"; }
warn()    { echo -e "${YELLOW}[$(date -u +%T)] WARN:${NC} $*"; }
error()   { echo -e "${RED}[$(date -u +%T)] ERROR:${NC} $*" >&2; }
die()     { error "$*"; exit 1; }

# ---------------------------------------------------------------------------
#  TimescaleDB backup (pg_dump lógico)
#  Para produção (Timescale Cloud): usar timescaledb-backup ou PITR nativo
# ---------------------------------------------------------------------------
backup_timescaledb() {
    local dest="${BACKUP_DIR}/timescaledb"
    mkdir -p "$dest"

    local file="${dest}/trio_transactions_${TIMESTAMP}.dump"
    log "Iniciando backup TimescaleDB → $file"

    # pg_dump em formato custom (comprimido, restaurável parcialmente)
    docker exec trio-timescaledb pg_dump \
        -U "${POSTGRES_USER:-trio}" \
        -d trio_transactions \
        --format=custom \
        --compress=9 \
        --no-acl \
        --no-owner \
        -f "/backups/trio_transactions_${TIMESTAMP}.dump" \
        || die "pg_dump do TimescaleDB falhou"

    # Copia do container para o host
    docker cp "trio-timescaledb:/backups/trio_transactions_${TIMESTAMP}.dump" "$file"

    local size
    size=$(du -sh "$file" | cut -f1)
    log "Backup TimescaleDB concluído: $file ($size)"

    # Metadados do backup para validação
    cat > "${dest}/trio_transactions_${TIMESTAMP}.meta" <<EOF
{
  "timestamp": "${TIMESTAMP}",
  "database": "trio_transactions",
  "type": "logical",
  "format": "pg_dump_custom",
  "compression": "gzip_9",
  "size_bytes": $(stat -c%s "$file" 2>/dev/null || stat -f%z "$file"),
  "file": "$(basename "$file")"
}
EOF

    # Validação básica
    docker exec trio-timescaledb pg_restore \
        -U "${POSTGRES_USER:-trio}" \
        --list "/backups/trio_transactions_${TIMESTAMP}.dump" \
        > /dev/null 2>&1 \
        && log "Backup TimescaleDB válido (pg_restore --list ok)" \
        || warn "Não foi possível validar o dump (pg_restore --list falhou)"
}

# ---------------------------------------------------------------------------
#  PostgreSQL Legado backup
# ---------------------------------------------------------------------------
backup_postgres_legado() {
    local dest="${BACKUP_DIR}/postgres-legado"
    mkdir -p "$dest"

    local file="${dest}/trio_legado_${TIMESTAMP}.dump"
    log "Iniciando backup PostgreSQL Legado → $file"

    docker exec trio-postgres-legado pg_dump \
        -U "${POSTGRES_USER:-trio}" \
        -d trio_legado \
        --format=custom \
        --compress=9 \
        --no-acl \
        --no-owner \
        -f "/backups/trio_legado_${TIMESTAMP}.dump" \
        || die "pg_dump do legado falhou"

    docker cp "trio-postgres-legado:/backups/trio_legado_${TIMESTAMP}.dump" "$file"

    local size
    size=$(du -sh "$file" | cut -f1)
    log "Backup PostgreSQL Legado concluído: $file ($size)"
}

# ---------------------------------------------------------------------------
#  ClickHouse backup (BACKUP TABLE para arquivo)
#  Em produção: usar clickhouse-backup (Altinity) + S3
# ---------------------------------------------------------------------------
backup_clickhouse() {
    local dest="${BACKUP_DIR}/clickhouse"
    mkdir -p "$dest"

    log "Iniciando backup ClickHouse..."

    # Usa o comando BACKUP DATABASE nativo do ClickHouse
    docker exec trio-clickhouse clickhouse-client \
        --user "${CLICKHOUSE_USER:-trio}" \
        --password "${CLICKHOUSE_PASSWORD:-trio2024}" \
        --query "BACKUP DATABASE trio_analytics TO Disk('backups', 'trio_analytics_${TIMESTAMP}') SETTINGS async=false" \
        || die "Backup ClickHouse falhou"

    log "Backup ClickHouse concluído: trio_analytics_${TIMESTAMP}"

    # Lista backups existentes no ClickHouse
    docker exec trio-clickhouse clickhouse-client \
        --user "${CLICKHOUSE_USER:-trio}" \
        --password "${CLICKHOUSE_PASSWORD:-trio2024}" \
        --query "SELECT name, size, num_files FROM system.backups" \
        || true
}

# ---------------------------------------------------------------------------
#  Limpeza de backups antigos
# ---------------------------------------------------------------------------
cleanup_old_backups() {
    log "Removendo backups com mais de ${RETENTION_DAYS} dias..."
    find "${BACKUP_DIR}" -name "*.dump" -mtime "+${RETENTION_DAYS}" -delete 2>/dev/null || true
    find "${BACKUP_DIR}" -name "*.meta" -mtime "+${RETENTION_DAYS}" -delete 2>/dev/null || true
    log "Limpeza concluída"
}

# ---------------------------------------------------------------------------
#  Resumo pós-backup
# ---------------------------------------------------------------------------
summary() {
    log "=== Resumo dos Backups ==="
    if [ -d "${BACKUP_DIR}" ]; then
        find "${BACKUP_DIR}" -name "*.dump" -newer "${BACKUP_DIR}" -printf "%f\t%s bytes\n" 2>/dev/null || \
        find "${BACKUP_DIR}" -name "*.dump" -exec ls -lh {} \; 2>/dev/null || true
    fi
    log "Backups armazenados em: ${BACKUP_DIR}"
    log "Comando de restore: bash desafio-3/backup/restore.sh [timescaledb|postgres] <arquivo.dump>"
}

# ---------------------------------------------------------------------------
#  Main
# ---------------------------------------------------------------------------
TARGET="${1:-all}"
mkdir -p "${BACKUP_DIR}"

case "$TARGET" in
    timescaledb)
        backup_timescaledb
        ;;
    postgres|postgres-legado)
        backup_postgres_legado
        ;;
    clickhouse)
        backup_clickhouse
        ;;
    all)
        log "Iniciando backup completo (todos os bancos)..."
        backup_timescaledb
        backup_postgres_legado
        backup_clickhouse
        cleanup_old_backups
        summary
        ;;
    *)
        echo "Uso: $0 [timescaledb|postgres|clickhouse|all]"
        exit 1
        ;;
esac

log "Backup '$TARGET' finalizado com sucesso às $(date -u +%Y-%m-%dT%H:%M:%SZ)"
