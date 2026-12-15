#!/usr/bin/env bash

set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "=== Infrastructure Docker ==="

docker compose ps -a

echo ""
echo "=== Processus applicatifs ==="

for name in producer spark dashboard; do
    pidfile=".runtime/${name}.pid"

    if [ -f "$pidfile" ] && \
       kill -0 "$(cat "$pidfile")" 2>/dev/null; then

        echo "[ACTIF] $name"
    else
        echo "[INACTIF] $name"
    fi
done

echo ""
echo "=== Kafka ==="

docker compose exec -T kafka \
    /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 \
    --topic velib-stations || true

echo ""
echo "=== MongoDB ==="

docker compose exec -T mongodb mongosh \
    --quiet velib_analytics --eval '
    printjson({
        stations_current: db.stations_current.countDocuments(),
        stations_history: db.stations_history.countDocuments(),
        station_metrics_5min: db.station_metrics_5min.countDocuments()
    });

    printjson(
        db.stations_current.find(
            {},
            {_id:0, station_name:1, collected_at:1}
        ).sort({collected_at:-1}).limit(1).toArray()
    );
' || true

echo ""
echo "=== Interfaces HTTP ==="

for port in 8080 8081 4040 8501; do
    if curl --max-time 5 -fsS \
        "http://localhost:$port" >/dev/null 2>&1; then

        echo "[OK] http://localhost:$port"
    else
        echo "[INDISPONIBLE] http://localhost:$port"
    fi
done

echo ""
echo "=== Derniers logs du producteur ==="

tail -5 logs/producer.log 2>/dev/null || true

echo ""
echo "=== Derniers logs Spark ==="

tail -5 logs/spark.log 2>/dev/null || true
