#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "=== Arret de Velib Real-Time Analytics ==="

stop_component() {
    local name="$1"
    local pidfile=".runtime/${name}.pid"

    if [ ! -f "$pidfile" ]; then
        echo "$name : aucun processus enregistre."
        return
    fi

    local pid
    pid=$(cat "$pidfile")

    if kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true

        for attempt in $(seq 1 15); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 1
        done

        echo "Signal d'arret envoye a $name."
    fi

    rm -f "$pidfile"
}

stop_component producer
stop_component dashboard

docker compose stop -t 30 spark-worker spark-master

stop_component spark

docker compose stop -t 30 kafka mongodb

echo ""
echo "Services arretes."
echo "Les donnees et checkpoints sont conserves."
