import os
import json
import time
import logging
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError


# Configuration
API_URL = os.getenv(
    "VELIB_API_URL",
    "https://velib-metropole-opendata.smovengo.cloud/"
    "opendata/Velib_Metropole/station_status.json"
)

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "velib-stations"
)

COLLECTION_INTERVAL = int(
    os.getenv("COLLECTION_INTERVAL", "60")
)


# Configuration des logs
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


def fetch_stations():
    """Récupère et valide les données de l'API Vélib'."""

    response = requests.get(API_URL, timeout=15)

    response.raise_for_status()

    payload = response.json()

    if not isinstance(payload, dict):
        raise ValueError("Réponse API invalide")

    data = payload.get("data")

    if not isinstance(data, dict):
        raise ValueError("Champ data invalide")

    stations = data.get("stations")

    if not isinstance(stations, list):
        raise ValueError("Liste des stations invalide")

    return stations


def normalize_station(station, collected_at):
    """Normalise les données d'une station."""

    if not isinstance(station, dict):
        raise ValueError("Station invalide")

    station_id = station.get("station_id")

    if station_id is None:
        raise ValueError("Identifiant de station manquant")

    bike_types = {}

    for item in station.get("num_bikes_available_types") or []:
        if isinstance(item, dict):
            bike_types.update(item)

    return {
        "station_id": str(station_id),
        "station_code": station.get("stationCode"),
        "num_bikes_available": station.get("num_bikes_available"),
        "num_docks_available": station.get("num_docks_available"),
        "mechanical_bikes": bike_types.get("mechanical"),
        "electric_bikes": bike_types.get("ebike"),
        "is_installed": station.get("is_installed"),
        "is_renting": station.get("is_renting"),
        "is_returning": station.get("is_returning"),
        "last_reported": station.get("last_reported"),
        "collected_at": collected_at
    }


def create_producer():
    """Initialise le producteur Kafka."""

    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=20,
        request_timeout_ms=30000
    )


def publish_stations(producer, stations):
    """Publie un message Kafka par station."""

    collected_at = datetime.now(timezone.utc).isoformat()

    pending = []
    failed = 0

    for station in stations:
        try:
            message = normalize_station(
                station,
                collected_at
            )

            future = producer.send(
                KAFKA_TOPIC,
                key=message["station_id"],
                value=message
            )

            pending.append(future)

        except (ValueError, TypeError, KafkaError) as error:
            failed += 1
            logger.warning("Publication impossible : %s", error)

    successful = 0

    for future in pending:
        try:
            future.get(timeout=30)
            successful += 1

        except KafkaError as error:
            failed += 1
            logger.error("Erreur Kafka : %s", error)

    logger.info(
        "Collecte terminée : %s messages confirmés, %s erreurs",
        successful,
        failed
    )


def main():
    """Exécute la collecte périodique."""

    producer = None

    logger.info("Démarrage du producteur Vélib'")
    logger.info("Serveur Kafka : %s", KAFKA_SERVER)
    logger.info("Topic Kafka : %s", KAFKA_TOPIC)
    logger.info("Intervalle : %s secondes", COLLECTION_INTERVAL)

    try:
        while True:
            started_at = time.monotonic()

            try:
                if producer is None:
                    producer = create_producer()

                stations = fetch_stations()

                logger.info(
                    "%s stations récupérées",
                    len(stations)
                )

                publish_stations(producer, stations)

            except requests.exceptions.RequestException as error:
                logger.error("Erreur API : %s", error)

            except (ValueError, TypeError) as error:
                logger.error("Données invalides : %s", error)

            except KafkaError as error:
                logger.error("Erreur Kafka : %s", error)

            elapsed = time.monotonic() - started_at

            time.sleep(
                max(0, COLLECTION_INTERVAL - elapsed)
            )

    except KeyboardInterrupt:
        logger.info("Arrêt du producteur")

    finally:
        if producer is not None:
            producer.close(timeout=10)


if __name__ == "__main__":
    main()
