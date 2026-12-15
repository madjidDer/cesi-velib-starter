#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "=== Tests du producteur Python ==="

.venv/bin/python -m unittest discover \
    -s tests \
    -p 'test_producer.py' \
    -v

echo ""
echo "=== Tests Spark ==="

docker compose cp \
    tests/test_spark.py \
    spark-master:/tmp/test_spark.py

docker compose exec -T \
    -e PYTHONPATH=/opt/spark/apps \
    spark-master \
    /opt/spark/bin/spark-submit \
    --master local[1] \
    --driver-memory 512m \
    --conf spark.ui.enabled=false \
    /tmp/test_spark.py

echo ""
echo "=== Tests MongoDB ==="

docker compose cp \
    tests/test_mongodb.py \
    spark-master:/tmp/test_mongodb.py

docker compose exec -T \
    -e PYTHONPATH=/opt/spark/apps \
    spark-master \
    /opt/spark/bin/spark-submit \
    --master local[1] \
    --driver-memory 512m \
    --conf spark.ui.enabled=false \
    /tmp/test_mongodb.py

echo ""
echo "=== Tous les tests ont reussi ==="
