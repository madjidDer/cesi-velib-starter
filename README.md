# Vélib' Real-Time Analytics

Pipeline de collecte, de traitement distribué et de visualisation
en temps réel des données publiques Vélib' Métropole.

## Architecture

```mermaid
flowchart LR
    API["API GBFS"] --> P["Python Producer"]
    P --> K["Apache Kafka"]
    K --> S["Spark Structured Streaming"]
    I["Station Information"] --> S
    S --> M["MongoDB"]
    S <--> C["Checkpoints"]
    M --> D["Streamlit Dashboard"]
```

## Stack technique

| Technologie | Version |
|---|---|
| Python | 3.14 recommandé |
| Apache Kafka | 3.9.1 |
| Apache Spark | 3.5.6 |
| MongoDB | 7.0.17 |
| Streamlit | 1.68.0 |
| Docker Compose | v2 |

## Fonctionnalités

- Collecte des données GBFS toutes les 60 secondes.
- Ingestion des observations dans Kafka.
- Nettoyage, déduplication et enrichissement avec Spark.
- Calcul des indicateurs de disponibilité et de saturation.
- Agrégations temporelles sur cinq minutes.
- Stockage MongoDB avec écritures idempotentes.
- Reprise après interruption grâce aux checkpoints.
- Dashboard interactif avec actualisation automatique.
- 25 tests automatisés.

## Prérequis

- Linux ou Ubuntu.
- Docker Engine et Docker Compose v2.
- Python avec le module venv.
- Git et curl.
- Accès sudo pour configurer les permissions.
- Connexion Internet.

Environnement de référence : 8 vCPU et 12 Go de RAM.

## Installation

```bash
git clone -b standalone https://github.com/madjidDer/cesi-velib-starter.git

cd cesi-velib-starter

bash scripts/setup.sh
```

Le script prépare automatiquement :

- L'environnement virtuel Python.
- Les dépendances applicatives.
- Les informations descriptives des stations.
- Les répertoires locaux.
- L'infrastructure Docker.
- Les permissions Spark.
- Le topic Kafka.

## Démarrage

```bash
bash scripts/start.sh
```

Le producteur, Spark et le dashboard sont lancés en arrière-plan.

Le premier démarrage de Spark peut prendre plusieurs minutes
en raison du téléchargement des dépendances.

## Interfaces

| Service | Adresse |
|---|---|
| Dashboard | http://localhost:8501 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| Spark Application | http://localhost:4040 |
| Kafka | localhost:9092 |
| MongoDB | mongodb://localhost:27017 |

Les services sont accessibles uniquement depuis la machine locale.

## Supervision

```bash
bash scripts/status.sh
```

Consulter les logs en temps réel :

```bash
tail -f logs/producer.log
tail -f logs/spark.log
tail -f logs/dashboard.log
```

## Arrêt

```bash
bash scripts/stop.sh
```

Les volumes Docker et les checkpoints sont conservés.

Pour redémarrer :

```bash
bash scripts/start.sh
```

## Tests

Avec l'infrastructure Docker démarrée :

```bash
bash scripts/test.sh
```

| Composant | Nombre de tests |
|---|---:|
| Producteur Python | 8 |
| Traitements Spark | 13 |
| Stockage MongoDB | 4 |
| Total | 25 |

Les tests MongoDB utilisent une base temporaire indépendante
des données applicatives.

## Configuration

Les valeurs par défaut permettent un démarrage sans configuration
supplémentaire.

| Variable | Valeur par défaut |
|---|---|
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 |
| SPARK_KAFKA_BOOTSTRAP_SERVERS | kafka:29092 |
| KAFKA_TOPIC | velib-stations |
| COLLECTION_INTERVAL | 60 |
| MONGO_URI | mongodb://mongodb:27017 |
| DASHBOARD_MONGO_URI | mongodb://localhost:27017 |
| MONGO_DATABASE | velib_analytics |

Le fichier .env.example présente les paramètres de référence.

Les scripts utilisent la configuration locale par défaut.
Pour modifier les paramètres Spark ou Kafka, adapter également
les scripts de lancement et la configuration Docker.

## Stockage

Base MongoDB : velib_analytics.

| Collection | Contenu |
|---|---|
| stations_current | Dernière observation par station |
| stations_history | Historique des observations |
| station_metrics_5min | Agrégations temporelles |

Vérification manuelle :

```bash
docker compose exec mongodb mongosh velib_analytics
```

## Persistance

| Emplacement | Contenu |
|---|---|
| Volume kafka_data | Messages Kafka |
| Volume mongodb_data | Documents MongoDB |
| Volume spark_data | Fichiers de travail Spark |
| Volume spark_ivy | Cache des dépendances |
| checkpoints/ | État des traitements streaming |
| data/ | Informations descriptives des stations |
| logs/ | Journaux applicatifs |
| .runtime/ | Identifiants des processus |

Ces données ne sont pas versionnées dans Git.

Un nouveau clonage démarre avec un nouvel environnement de données.

Pour conserver les données existantes lors d'une migration,
sauvegarder les volumes Kafka et MongoDB ainsi que les checkpoints
de manière cohérente, après arrêt du pipeline.

## Structure du projet

```text
.
├── producer/
├── spark/
├── dashboard/
├── scripts/
│   ├── setup.sh
│   ├── start.sh
│   ├── stop.sh
│   ├── status.sh
│   └── test.sh
├── tests/
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Dépannage

### Kafka indisponible

```bash
docker compose ps
docker compose logs --tail=100 kafka
```

### Spark ne démarre pas

```bash
tail -100 logs/spark.log
docker compose logs --tail=100 spark-worker
```

### Dashboard sans données

Vérifier que le producteur fonctionne et que MongoDB est alimenté :

```bash
bash scripts/status.sh
```

Les agrégations temporelles deviennent disponibles après
la finalisation des premières fenêtres par le watermark.

### Redémarrage complet

```bash
bash scripts/stop.sh
bash scripts/start.sh
```

Ne pas supprimer les volumes ou les checkpoints pour un simple
redémarrage.

## Sécurité

Cette infrastructure est conçue pour une utilisation locale.

Les ports sont limités à localhost. Kafka et MongoDB ne disposent
pas d'une authentification de production.

Une exposition externe nécessite une configuration de sécurité
supplémentaire.

## Auteur

Madjid DERMEL
