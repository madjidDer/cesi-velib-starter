#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "=== Installation de Velib Real-Time Analytics ==="

for command in docker python3 curl; do
    command -v "$command" >/dev/null || {
        echo "Commande manquante : $command"
        exit 1
    }
done

docker compose version >/dev/null
docker info >/dev/null

echo "[1/7] Preparation de Python"

python3 -m venv .venv

.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip install -r dashboard/requirements.txt
.venv/bin/python -m pip check

echo "[2/7] Preparation des repertoires"

mkdir -p data checkpoints logs

echo "[3/7] Telechargement des informations des stations"

curl --fail --silent --show-error \
    --retry 3 \
    --max-time 60 \
    "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json" \
    -o data/station_information.json.tmp

.venv/bin/python -m json.tool \
    data/station_information.json.tmp >/dev/null

mv data/station_information.json.tmp \
   data/station_information.json

echo "[4/7] Demarrage de Docker Compose"

docker compose up -d --build

echo "[5/7] Configuration des permissions Spark"

SPARK_UID=$(docker compose exec -T spark-worker id -u)
SPARK_GID=$(docker compose exec -T spark-worker id -g)

sudo chown -R "$SPARK_UID:$SPARK_GID" checkpoints

docker compose exec -T -u root spark-worker \
    chown -R "$SPARK_UID:$SPARK_GID" /opt/spark/work

docker compose exec -T -u root spark-worker \
    chmod -R u+rwX /opt/spark/work

docker compose exec -T -u root spark-master \
    chown -R "$SPARK_UID:$SPARK_GID" /tmp/.ivy2

echo "[6/7] Attente de Kafka"

READY=0

for attempt in $(seq 1 30); do
    if docker compose exec -T kafka \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --list >/dev/null 2>&1; then

        READY=1
        break
    fi

    sleep 5
done

if [ "$READY" -ne 1 ]; then
    echo "Kafka indisponible."
    exit 1
fi

echo "[7/7] Creation du topic Kafka"

docker compose exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create \
    --if-not-exists \
    --topic velib-stations \
    --partitions 3 \
    --replication-factor 1

docker compose ps

echo ""
echo "Installation terminee."
echo "Demarrer le projet : bash scripts/start.sh"
