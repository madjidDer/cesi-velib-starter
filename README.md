# Vélib' Real-Time Analytics

Projet Big Data réalisé dans le cadre du module INF103 — Traitement distribué au CESI.

## 1. Présentation

Vélib' Real-Time Analytics est une plateforme de collecte, de traitement distribué, de stockage et de visualisation des données du réseau Vélib' Métropole.

Le projet exploite les données publiques GBFS afin de suivre la disponibilité des vélos et des places libres, l'état des stations et l'évolution des indicateurs dans le temps.

## 2. Architecture

```mermaid
flowchart LR
    A["API Vélib' GBFS"] --> B["Producteur Python"]
    B --> C["Apache Kafka"]
    C --> D["Spark Structured Streaming"]
    H["Informations des stations"] --> D
    D --> E["MongoDB"]
    D <--> I["Checkpoints persistants"]
    E --> F["Dashboard Streamlit"]
    F --> G["Utilisateur"]
```

### Composants

| Composant | Technologie | Rôle |
|---|---|---|
| Source | API GBFS | Données publiques Vélib' |
| Collecte | Python | Collecte et normalisation |
| Messagerie | Apache Kafka 3.9.1 | Transport des observations |
| Traitement | Apache Spark 3.5.6 | Traitement distribué |
| Stockage | MongoDB 7.0.17 | Persistance des résultats |
| Visualisation | Streamlit et Plotly | Dashboard interactif |
| Infrastructure | Docker Compose | Déploiement des services |
| Tests | unittest | Validation automatisée |

## 3. Fonctionnalités

- Collecte automatique des données toutes les 60 secondes.
- Publication des observations dans Kafka.
- Traitement distribué avec Spark Structured Streaming.
- Validation, nettoyage et déduplication des observations.
- Enrichissement avec les informations géographiques des stations.
- Calcul des indicateurs de disponibilité et de saturation.
- Agrégations temporelles sur des fenêtres de cinq minutes.
- Persistance des checkpoints et reprise après interruption.
- Stockage des observations et des résultats dans MongoDB.
- Protection des observations récentes contre les écritures anciennes.
- Détection des anomalies de capacité.
- Dashboard interactif avec actualisation automatique.
- Tests automatisés du producteur, des traitements et du stockage.

## 4. Structure du projet

```text
cesi-velib-starter/
├── producer/
│   └── velib_producer.py
├── spark/
│   ├── Dockerfile
│   ├── velib_streaming.py
│   ├── schemas.py
│   ├── transformations.py
│   ├── station_information.py
│   ├── indicators.py
│   ├── aggregations.py
│   └── mongodb_sink.py
├── dashboard/
│   ├── app.py
│   ├── database.py
│   └── requirements.txt
├── tests/
│   ├── test_producer.py
│   ├── test_spark.py
│   └── test_mongodb.py
├── docs/
│   ├── api-analysis.md
│   ├── architecture.md
│   └── preuves/
├── scripts/
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

Les répertoires data/ et checkpoints/ sont créés localement lors de la préparation de l'environnement.

## 5. Prérequis

- Linux ou environnement compatible Docker.
- Docker Engine.
- Docker Compose v2.
- Python 3.10 ou supérieur, compatible avec les dépendances.
- Git.
- curl.
- Connexion Internet pour accéder à l'API et télécharger les dépendances.

## 6. Installation

### Cloner le dépôt

```bash
git clone https://github.com/madjidDer/cesi-velib-starter.git
cd cesi-velib-starter
```

### Préparer Python

```bash
python3 -m venv .venv
source .venv/bin/activate

pip install --upgrade pip
pip install -r requirements.txt
pip install -r dashboard/requirements.txt
```

### Préparer les répertoires locaux

```bash
mkdir -p data checkpoints
```

### Télécharger les informations des stations

```bash
curl --fail --silent --show-error \
  "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json" \
  -o data/station_information.json
```

### Démarrer l'infrastructure

```bash
docker compose up -d --build
docker compose ps
```

### Configurer les permissions Spark

```bash
SPARK_UID=$(docker compose exec -T spark-worker id -u)
SPARK_GID=$(docker compose exec -T spark-worker id -g)

sudo chown -R "$SPARK_UID:$SPARK_GID" checkpoints

docker compose exec -u root spark-worker \
  chown -R "$SPARK_UID:$SPARK_GID" /opt/spark/work

docker compose exec -u root spark-master \
  chown -R "$SPARK_UID:$SPARK_GID" /tmp/.ivy2
```

### Créer le topic Kafka

```bash
docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic velib-stations \
  --partitions 3 \
  --replication-factor 1
```

## 7. Exécution du pipeline

### Terminal 1 — Producteur Python

```bash
source .venv/bin/activate
python producer/velib_producer.py
```

Le producteur interroge périodiquement l'API GBFS et publie les observations dans le topic velib-stations.

### Terminal 2 — Spark Structured Streaming

```bash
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
```

### Terminal 3 — Dashboard

```bash
source .venv/bin/activate

streamlit run dashboard/app.py \
  --server.address 127.0.0.1 \
  --server.port 8501 \
  --server.headless true \
  --browser.gatherUsageStats false
```

## 8. Interfaces et services

| Service | Adresse locale |
|---|---|
| Kafka | localhost:9092 |
| Spark Master | spark://localhost:7077 |
| Spark Master UI | http://localhost:8080 |
| Spark Worker UI | http://localhost:8081 |
| Spark Application UI | http://localhost:4040 |
| MongoDB | mongodb://localhost:27017 |
| Dashboard | http://localhost:8501 |

## 9. Configuration

Les paramètres sont configurables à travers les variables d'environnement.

Le fichier .env.example présente les paramètres disponibles.

| Variable | Valeur par défaut |
|---|---|
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 |
| SPARK_KAFKA_BOOTSTRAP_SERVERS | kafka:29092 |
| KAFKA_TOPIC | velib-stations |
| COLLECTION_INTERVAL | 60 |
| MONGO_URI | mongodb://mongodb:27017 |
| DASHBOARD_MONGO_URI | mongodb://localhost:27017 |
| MONGO_DATABASE | velib_analytics |

Pour personnaliser les paramètres des programmes Python exécutés sur l'hôte, exporter les variables avant leur lancement.

Les variables destinées au traitement Spark peuvent être transmises avec l'option -e de docker compose exec.

## 10. Indicateurs analytiques

| Indicateur | Définition |
|---|---|
| Vélos disponibles | Nombre de vélos disponibles |
| Places libres | Nombre de places disponibles |
| Station vide | Aucun vélo disponible |
| Station presque vide | Entre 1 et 3 vélos disponibles |
| Station pleine | Aucune place libre |
| Station presque pleine | Entre 1 et 3 places libres |
| Station opérationnelle | Station installée et autorisant la location |
| Taux d'occupation | Vélos disponibles / capacité déclarée × 100 |
| Anomalie de capacité | Nombre de vélos supérieur à la capacité déclarée |
| Ancienneté des données | Écart temporel entre collecte et dernier état API |

Les valeurs sources sont conservées. Un taux d'occupation incohérent n'est pas calculé.

Les agrégations temporelles calculent notamment :

- Le nombre d'observations par fenêtre.
- La disponibilité moyenne des vélos.
- La disponibilité moyenne des places.
- Les disponibilités minimale et maximale.
- Les moyennes par type de vélo.
- Le taux d'occupation moyen.

## 11. Stockage MongoDB

Base de données : velib_analytics.

| Collection | Contenu |
|---|---|
| stations_current | Dernière observation de chaque station |
| stations_history | Historique des observations |
| station_metrics_5min | Indicateurs agrégés par station et fenêtre |

Les identifiants déterministes permettent des écritures idempotentes.

La collection stations_current utilise une mise à jour atomique conditionnelle afin de préserver l'observation la plus récente.

### Vérifier les collections

```bash
docker compose exec -T mongodb mongosh \
  velib_analytics --eval '
    printjson({
        stations: db.stations_current.countDocuments(),
        history: db.stations_history.countDocuments(),
        aggregations: db.station_metrics_5min.countDocuments()
    })
'
```

## 12. Checkpoints et reprise

Spark conserve les informations nécessaires à la reprise du traitement dans des checkpoints persistants.

Les requêtes utilisent des checkpoints distincts pour le stockage des stations et les agrégations temporelles.

Le watermark est configuré à dix minutes. Les fenêtres de cinq minutes sont publiées en mode append après leur finalisation.

La reprise après interruption a été vérifiée expérimentalement.

## 13. Dashboard

Le dashboard présente :

- Une vue globale du réseau.
- Une carte interactive des stations.
- La répartition des vélos mécaniques et électriques.
- La répartition des stations par état.
- Le classement des stations critiques.
- Les séries temporelles par station.
- La fraîcheur des observations.
- Les anomalies de capacité détectées.

Les captures d'écran sont disponibles dans docs/preuves/.

## 14. Tests automatisés

### Producteur Python

```bash
source .venv/bin/activate

python -m unittest discover \
  -s tests -p 'test_producer.py' -v
```

### Traitements Spark

```bash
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
```

### Stockage MongoDB

```bash
docker compose cp \
  tests/test_mongodb.py \
  spark-master:/tmp/test_mongodb.py

docker compose exec -T \
  -e PYTHONPATH=/opt/spark/apps \
  spark-master \
  /opt/spark/bin/spark-submit \
  --master local[1] \
  --driver-memory 512m \
  /tmp/test_mongodb.py
```

### Résultats des tests

| Catégorie | Tests réussis |
|---|---:|
| Producteur Python | 8/8 |
| Transformations et indicateurs Spark | 13/13 |
| Stockage MongoDB | 4/4 |
| Total | 25/25 |

Les résultats d'exécution sont conservés dans docs/preuves/.

## 15. Résultats expérimentaux

Résultats relevés le 15 décembre 2026 :

| Indicateur | Résultat |
|---|---:|
| Stations enregistrées | 1 525 |
| Observations historiques | 301 950 |
| Documents d'agrégation | 51 850 |
| Anomalies de capacité détectées | 10 |
| Taux d'occupation supérieurs à 100 % | 0 |
| Tests automatisés réussis | 25/25 |

Ces valeurs correspondent à un instant donné et évoluent avec les collectes.

## 16. Sécurité

- Ports Docker accessibles uniquement depuis localhost.
- Dashboard accessible uniquement depuis localhost.
- Configuration externalisée.
- Exclusion des fichiers .env du dépôt Git.
- Exclusion des données locales et des checkpoints.
- Base de test MongoDB isolée des données réelles.

L'infrastructure est destinée à un environnement pédagogique local.

## 17. Arrêt des services

Arrêter le producteur et le dashboard avec Ctrl+C.

```bash
docker compose stop
```

Pour redémarrer les conteneurs :

```bash
docker compose start
```

Les données persistantes et les checkpoints sont conservés.

## 18. Documentation complémentaire

- [Analyse de l'API GBFS](docs/api-analysis.md)
- [Architecture technique](docs/architecture.md)
- [Preuves d'exécution](docs/preuves/)

## 19. Preuves d'exécution et validation

Cette section présente les résultats obtenus lors de la validation
du pipeline Vélib' Real-Time Analytics.

### 19.1. Infrastructure Docker

L'infrastructure repose sur quatre conteneurs assurant le transport,
le traitement distribué et le stockage des données.

**Preuves techniques :**

- [État des conteneurs Docker](docs/preuves/docker-status.txt)
- [Configuration réseau sécurisée](docs/preuves/docker-secured.txt)

### 19.2. Collecte et ingestion Kafka

Le producteur Python collecte les observations Vélib' et les publie
dans le topic `velib-stations`, composé de trois partitions.

La réception des messages a été vérifiée à l'aide du consommateur Kafka.

**Preuves techniques :**

- [Configuration du topic Kafka](docs/preuves/kafka-topic.txt)
- [Exemples de messages Kafka reçus](docs/preuves/kafka-messages.jsonl)

### 19.3. Cluster Apache Spark

Le cluster Spark fonctionne en mode Standalone avec un Master
et un Worker chargé de l'exécution distribuée des traitements.

![Interface Spark Master](docs/preuves/Spark_Master.png)

*Figure 1 — Interface d'administration du cluster Apache Spark.*

**Preuves techniques :**

- [État du Spark Master](docs/preuves/spark-master.json)
- [Informations de l'application Spark](docs/preuves/spark-application.json)

### 19.4. Spark Structured Streaming

Spark consomme les messages Kafka et exécute les traitements
par micro-batches.

![Spark Structured Streaming](docs/preuves/Structured_Streaming.png)

*Figure 2 — Exécution de l'application Spark Structured Streaming.*

**Preuves techniques :**

- [Checkpoints du traitement streaming](docs/preuves/spark-checkpoints.txt)
- [Résultats du nettoyage et de l'enrichissement](docs/preuves/spark-enriched-results.txt)
- [Checkpoints du traitement enrichi](docs/preuves/spark-enriched-checkpoints.txt)
- [Application Spark enrichie](docs/preuves/spark-enriched-application.json)

### 19.5. Calcul des indicateurs analytiques

Les observations sont transformées afin de calculer les indicateurs
de disponibilité, de saturation, d'état opérationnel et d'occupation
des stations.

![Traitement des indicateurs Spark](docs/preuves/spark-indicators-streaming.png)

*Figure 3 — Exécution du traitement streaming des indicateurs.*

**Exemples de résultats observés :**

| Station | Vélos disponibles | Places libres | Taux d'occupation |
|---|---:|---:|---:|
| Bréguet - Sabin | 18 | 15 | 54,55 % |
| Cité Riverin | 3 | 12 | 16,67 % |
| Claude Vellefaux | 0 | 32 | 0 % |
| Gare d'Austerlitz | 23 | 3 | 85,19 % |

**Preuves techniques :**

- [Résultats des indicateurs](docs/preuves/spark-indicators-results.txt)
- [Checkpoints des indicateurs](docs/preuves/spark-indicators-checkpoints.txt)
- [Informations de l'application](docs/preuves/spark-indicators-application.json)

### 19.6. Agrégations temporelles

Les observations sont regroupées par station dans des fenêtres
temporelles de cinq minutes.

Les traitements calculent les disponibilités moyennes, minimales
et maximales ainsi que le nombre d'observations par fenêtre.

**Preuves techniques :**

- [Résultats des agrégations temporelles](docs/preuves/spark-aggregations-results.txt)
- [Checkpoints des agrégations](docs/preuves/spark-aggregations-checkpoints.txt)

### 19.7. Reprise après interruption

Un test de redémarrage du cluster Spark a été réalisé afin de vérifier
la reprise du traitement à partir des checkpoints persistants.

| Indicateur | Résultat |
|---|---|
| Dernier batch avant interruption | 41 |
| Premier batch après redémarrage | 42 |
| Batch suivant | 43 |
| Nouveaux messages Kafka entre les relevés | 4 575 |
| Reprise sur checkpoint | Validée |

**Preuves techniques :**

- [État avant interruption](docs/preuves/recovery-before.txt)
- [État après redémarrage](docs/preuves/recovery-after.txt)
- [Reprise des micro-batches](docs/preuves/recovery-batches.txt)

### 19.8. Persistance MongoDB

Les observations individuelles et les agrégations sont enregistrées
dans la base `velib_analytics`.

| Collection | Nombre de documents relevé |
|---|---:|
| stations_current | 1 525 |
| stations_history | 301 950 |
| station_metrics_5min | 51 850 |

Ces résultats correspondent à un relevé expérimental réalisé
le 15 décembre 2026.

**Preuves techniques :**

- [Résultats et exemples de documents MongoDB](docs/preuves/mongodb-results.txt)
- [Enregistrement des micro-batches](docs/preuves/mongodb-batches.txt)
- [Configuration des index MongoDB](docs/preuves/mongodb-indexes.txt)
- [Résultats après corrections](docs/preuves/mongodb-corrections-results.txt)
- [Validation des traitements après corrections](docs/preuves/spark-corrections-batches.txt)

### 19.9. Dashboard interactif

#### Vue globale du réseau

Le dashboard présente les principaux indicateurs du réseau Vélib'
ainsi qu'une carte interactive des stations.

![Vue globale du dashboard](docs/preuves/dashboard-overview.png)

*Figure 4 — Vue globale et cartographie des stations Vélib'.*

#### Répartition des vélos et état des stations

Cette interface permet de visualiser la répartition des vélos
mécaniques et électriques ainsi que les différents états des stations.

![Répartition des vélos et des stations](docs/preuves/dashboard-distribution.png)

*Figure 5 — Répartition des vélos et des états des stations.*

#### Analyse des stations critiques

Les stations présentant une faible disponibilité de vélos
ou de places libres sont identifiées et classées.

![Stations critiques](docs/preuves/dashboard-critical-stations.png)

*Figure 6 — Identification des stations critiques.*

#### Analyse temporelle

Les agrégations sur cinq minutes permettent de suivre l'évolution
de la disponibilité des vélos et des places libres par station.

![Séries temporelles](docs/preuves/dashboard-timeseries.png)

*Figure 7 — Analyse temporelle de la disponibilité par station.*

### 19.10. Tests automatisés

La validation automatisée couvre le producteur Python,
les transformations Spark, les indicateurs analytiques,
les agrégations temporelles et la protection des données MongoDB.

| Composant | Tests exécutés | Tests réussis | Statut |
|---|---:|---:|---|
| Producteur Python | 8 | 8 | Validé |
| Transformations Spark | 3 | 3 | Validé |
| Indicateurs analytiques | 8 | 8 | Validé |
| Agrégations temporelles | 2 | 2 | Validé |
| Stockage MongoDB | 4 | 4 | Validé |
| **Total** | **25** | **25** | **100 %** |

**Preuves techniques :**

- [Résultats des tests du producteur](docs/preuves/tests-producer.txt)
- [Résultats des tests Spark](docs/preuves/tests-spark.txt)
- [Résultats des tests MongoDB](docs/preuves/tests-mongodb.txt)

### 19.11. Synthèse de la validation

| Fonctionnalité | Statut |
|---|---|
| Déploiement Docker Compose | Validé |
| Collecte des données GBFS | Validé |
| Publication et consommation Kafka | Validé |
| Traitement distribué Spark | Validé |
| Nettoyage et enrichissement | Validé |
| Calcul des indicateurs | Validé |
| Agrégations sur cinq minutes | Validé |
| Reprise après interruption | Validé |
| Persistance MongoDB | Validé |
| Dashboard interactif | Validé |
| Restriction des ports à localhost | Validé |
| Tests automatisés | 25/25 |

Les preuves d'exécution sont regroupées dans le répertoire
[docs/preuves/](docs/preuves/).

## 20. Contexte académique

- Établissement : CESI.
- Module : INF103 — Traitement distribué.
- Projet : Vélib' Real-Time Analytics.
- Auteur : Madjid DERMEL.
- Date : décembre 2026.
