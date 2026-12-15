#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [ ! -x .venv/bin/python ] || \
   [ ! -f data/station_information.json ]; then
    echo "Executer d'abord bash scripts/setup.sh"
    exit 1
fi

mkdir -p logs .runtime

start_component() {
    local name="$1"
    shift

    local pidfile=".runtime/${name}.pid"

    if [ -f "$pidfile" ]; then
        local pid
        pid=$(cat "$pidfile")

        if kill -0 "$pid" 2>/dev/null; then
            echo "$name est deja actif (PID $pid)."
            return
        fi

        rm -f "$pidfile"
    fi

    nohup "$@" > "logs/${name}.log" 2>&1 < /dev/null &

    local pid=$!
    echo "$pid" > "$pidfile"

    sleep 2

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "Echec du demarrage de $name."
        tail -20 "logs/${name}.log"
        rm -f "$pidfile"
        return 1
    fi

    echo "$name demarre (PID $pid)."
}

echo "=== Demarrage de Velib Real-Time Analytics ==="

docker compose up -d

READY=0

for attempt in $(seq 1 30); do
    if docker compose exec -T kafka \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --describe --topic velib-stations \
        >/dev/null 2>&1 && \
       curl -fsS http://localhost:8080/json/ \
        >/dev/null 2>&1 && \
       docker compose exec -T mongodb mongosh \
        --quiet --eval 'db.adminCommand({ping:1})' \
        >/dev/null 2>&1; then

        READY=1
        break
    fi

    sleep 5
done

if [ "$READY" -ne 1 ]; then
    echo "Infrastructure indisponible."
    echo "Verifier avec docker compose ps"
    exit 1
fi

start_component producer \
    .venv/bin/python -u producer/velib_producer.py

start_component spark \
    docker compose exec -T spark-master \
    /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 1g \
    --executor-cores 2 \
    --total-executor-cores 2 \
    --conf spark.driver.host=spark-master \
    --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
    --py-files /opt/spark/apps/schemas.py,/opt/spark/apps/transformations.py,/opt/spark/apps/station_information.py,/opt/spark/apps/indicators.py,/opt/spark/apps/aggregations.py,/opt/spark/apps/mongodb_sink.py \
    /opt/spark/apps/velib_streaming.py

start_component dashboard \
    .venv/bin/streamlit run dashboard/app.py \
    --server.address 127.0.0.1 \
    --server.port 8501 \
    --server.headless true \
    --browser.gatherUsageStats false

echo ""
echo "Demarrage des composants effectue."
echo "Le chargement initial de Spark peut prendre plusieurs minutes."
echo ""
echo "Dashboard : http://localhost:8501"
echo "Spark Master : http://localhost:8080"
echo "Spark Worker : http://localhost:8081"
echo "Spark Application : http://localhost:4040"
echo ""
echo "Verification : bash scripts/status.sh"
