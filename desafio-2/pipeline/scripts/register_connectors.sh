#!/usr/bin/env bash
# =============================================================================
#  Registro dos conectores Debezium no Kafka Connect
#
#  Uso:
#    bash desafio-2/pipeline/scripts/register_connectors.sh
#
#  Pré-requisito: kafka-connect e os bancos devem estar healthy
#    docker-compose ps  →  todos os serviços Up (healthy)
# =============================================================================

set -euo pipefail

CONNECT_URL="${KAFKA_CONNECT_URL:-http://localhost:8083}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONNECTORS_DIR="$SCRIPT_DIR/../debezium"

wait_for_connect() {
    echo "Aguardando Kafka Connect ficar disponível em $CONNECT_URL ..."
    local max=30
    local i=0
    until curl -sf "$CONNECT_URL/connectors" > /dev/null 2>&1; do
        i=$((i + 1))
        if [ "$i" -ge "$max" ]; then
            echo "ERRO: Kafka Connect não respondeu após ${max} tentativas" >&2
            exit 1
        fi
        echo "  tentativa $i/$max — aguardando 3s..."
        sleep 3
    done
    echo "Kafka Connect disponível."
}

register_connector() {
    local file="$1"
    local name
    name=$(python3 -c "import json,sys; d=json.load(open('$file')); print(d['name'])")

    # Verifica se já existe
    local http_code
    http_code=$(curl -s -o /dev/null -w "%{http_code}" "$CONNECT_URL/connectors/$name")

    if [ "$http_code" = "200" ]; then
        echo "  Conector '$name' já existe — atualizando configuração..."
        curl -sf -X PUT \
            -H "Content-Type: application/json" \
            --data "$(python3 -c "import json; d=json.load(open('$file')); print(json.dumps(d['config']))")" \
            "$CONNECT_URL/connectors/$name/config"
    else
        echo "  Registrando conector '$name'..."
        curl -sf -X POST \
            -H "Content-Type: application/json" \
            --data @"$file" \
            "$CONNECT_URL/connectors"
    fi
    echo ""
}

check_connector_status() {
    local name="$1"
    local status
    status=$(curl -sf "$CONNECT_URL/connectors/$name/status" | python3 -c "
import json, sys
d = json.load(sys.stdin)
state = d['connector']['state']
tasks = d.get('tasks', [])
task_states = [t['state'] for t in tasks]
print(f'  {name}: connector={state}, tasks={task_states}')
")
    echo "$status"
}

# -----------------------------------------------------------------------
main() {
    wait_for_connect

    echo ""
    echo "Registrando conectores..."
    for f in "$CONNECTORS_DIR"/*.json; do
        register_connector "$f"
    done

    echo ""
    echo "Aguardando 5s para os conectores iniciarem..."
    sleep 5

    echo ""
    echo "Status dos conectores:"
    for f in "$CONNECTORS_DIR"/*.json; do
        name=$(python3 -c "import json; print(json.load(open('$f'))['name'])")
        check_connector_status "$name"
    done

    echo ""
    echo "Registro concluído. Use 'docker logs trio-kafka-connect' para acompanhar."
}

main "$@"
