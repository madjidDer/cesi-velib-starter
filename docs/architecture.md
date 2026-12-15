# Architecture technique — Vélib' Real-Time Analytics

## 1. Architecture générale

```mermaid
flowchart TB
    subgraph Source["Sources de données"]
        API["GBFS station_status"]
        INFO["GBFS station_information"]
    end

    subgraph Ingestion["Collecte et ingestion"]
        P["Producteur Python"]
        K["Apache Kafka : velib-stations"]
    end

    subgraph Processing["Spark Structured Streaming"]
        R["Lecture Kafka et parsing JSON"]
        C["Nettoyage et déduplication"]
        E["Enrichissement des stations"]
        I["Calcul des indicateurs"]
        A["Agrégations sur 5 minutes"]
        CP["Checkpoints persistants"]
    end

    subgraph Storage["MongoDB"]
        M1["stations_current"]
        M2["stations_history"]
        M3["station_metrics_5min"]
    end

    subgraph Visualization["Visualisation"]
        D["Dashboard Streamlit"]
    end

    API --> P
    P --> K
    K --> R
    R --> C
    C --> E
    INFO --> E
    E --> I
    I --> M1
    I --> M2
    I --> A
    A --> M3
    I <--> CP
    A <--> CP
    M1 --> D
    M3 --> D
```

## 2. Infrastructure technique

L'infrastructure repose sur Docker Compose.

| Conteneur | Technologie | Responsabilité |
|---|---|---|
| cesi-kafka | Apache Kafka 3.9.1 | Transport des observations |
| cesi-spark-master | Apache Spark 3.5.6 | Coordination du cluster |
| cesi-spark-worker | Apache Spark 3.5.6 | Exécution des traitements |
| cesi-mongodb | MongoDB 7.0.17 | Stockage persistant |

Le producteur Python et le dashboard Streamlit sont exécutés
directement sur la machine hôte.

## 3. Flux de traitement

1. Interrogation de l'API GBFS.
2. Validation et normalisation des observations.
3. Publication des messages dans Kafka.
4. Lecture distribuée des messages par Spark.
5. Désérialisation des données JSON.
6. Nettoyage et déduplication.
7. Enrichissement avec les informations descriptives.
8. Calcul des indicateurs analytiques.
9. Agrégations temporelles sur cinq minutes.
10. Persistance des résultats dans MongoDB.
11. Visualisation interactive avec Streamlit.

## 4. Configuration Kafka

| Paramètre | Valeur |
|---|---|
| Mode | KRaft |
| Topic | velib-stations |
| Partitions | 3 |
| Facteur de réplication | 1 |
| Clé de partitionnement | station_id |
| Listener interne | kafka:29092 |
| Listener externe | localhost:9092 |
| Format des messages | JSON |
| Fréquence de collecte | 60 secondes |

Kafka assure le découplage entre le producteur et le traitement
distribué.

Les messages sont conservés dans un volume Docker persistant.

## 5. Configuration Spark

| Paramètre | Valeur |
|---|---|
| Version | 3.5.6 |
| Mode | Standalone |
| Nombre de workers | 1 |
| Coeurs du worker | 2 |
| Mémoire du worker | 2 Go |
| Mémoire du driver | 2 Go |
| Mémoire de l'executor | 1 Go |
| Partitions de shuffle | 3 |
| Maximum d'offsets par micro-batch | 10 000 |
| Fenêtre temporelle | 5 minutes |
| Watermark | 10 minutes |
| Intervalle de traitement | 30 secondes |
| Fuseau horaire | UTC |

Spark Structured Streaming assure le traitement continu
des observations provenant de Kafka.

## 6. Organisation des traitements Spark

| Module | Responsabilité |
|---|---|
| schemas.py | Définition du schéma des messages |
| transformations.py | Nettoyage et déduplication |
| station_information.py | Enrichissement des observations |
| indicators.py | Calcul des indicateurs |
| aggregations.py | Agrégations temporelles |
| mongodb_sink.py | Persistance des résultats |
| velib_streaming.py | Orchestration du pipeline |

Deux requêtes streaming assurent respectivement le stockage
des observations individuelles et celui des agrégations temporelles.

## 7. Modèle de stockage MongoDB

Base de données : velib_analytics.

### stations_current

Contient la dernière observation connue de chaque station.

Identifiant :

```text
_id = station_id
```

Une mise à jour atomique conditionnelle protège les observations
récentes contre les écritures anciennes.

### stations_history

Contient l'historique des observations individuelles.

Identifiant :

```text
_id = station_id + collected_at
```

### station_metrics_5min

Contient les indicateurs agrégés par station et par fenêtre.

Identifiant :

```text
_id = station_id + window_start
```

Les identifiants déterministes permettent des écritures
idempotentes dans les collections.

## 8. Persistance et reprise

| Volume ou répertoire | Utilisation |
|---|---|
| kafka_data | Persistance des messages Kafka |
| mongodb_data | Persistance des documents MongoDB |
| spark_data | Fichiers de travail Spark |
| spark_ivy | Cache des dépendances Spark |
| checkpoints/ | État des requêtes streaming |
| data/ | Informations descriptives des stations |

Les checkpoints permettent de reprendre le traitement
après une interruption.

Les requêtes utilisent des checkpoints distincts :

```text
checkpoints/mongodb_stations/
checkpoints/mongodb_aggregations_v2/
```

## 9. Architecture réseau

```mermaid
flowchart LR
    subgraph Host["Machine Ubuntu"]
        P["Producteur Python"]
        D["Dashboard Streamlit"]
        B["Navigateur"]
    end

    subgraph Docker["Réseau Docker Compose"]
        K["Kafka"]
        SM["Spark Master"]
        SW["Spark Worker"]
        M["MongoDB"]
    end

    P -->|"localhost:9092"| K
    SM -->|"kafka:29092"| K
    SM <-->|"7077 et ports internes"| SW
    SW -->|"mongodb:27017"| M
    SM -->|"mongodb:27017"| M
    D -->|"localhost:27017"| M
    B -->|"localhost:8501"| D
```

## 10. Interfaces et ports

| Service | Port | Exposition |
|---|---:|---|
| Kafka | 9092 | Localhost |
| Spark Master | 7077 | Localhost |
| Spark Master UI | 8080 | Localhost |
| Spark Worker UI | 8081 | Localhost |
| Spark Application UI | 4040 | Localhost |
| MongoDB | 27017 | Localhost |
| Streamlit | 8501 | Localhost |

## 11. Sécurité et fiabilité

Les mesures mises en place comprennent :

- Restriction des ports publiés à localhost.
- Exclusion des fichiers sensibles du versionnement.
- Configuration par variables d'environnement.
- Gestion des erreurs HTTP et réseau.
- Validation des données entrantes.
- Déduplication des observations.
- Détection des anomalies de capacité.
- Protection des observations récentes.
- Écritures MongoDB idempotentes.
- Persistance des checkpoints.
- Isolation des données utilisées par les tests MongoDB.

L'environnement est destiné à une utilisation pédagogique locale.

## 12. Visualisation

Le dashboard Streamlit exploite les collections MongoDB
pour présenter les résultats analytiques.

Il propose :

- Une vue globale du réseau.
- Une carte interactive des stations.
- Les indicateurs de disponibilité.
- La répartition des types de vélos.
- Le classement des stations critiques.
- Les séries temporelles par station.
- La fraîcheur des données.
- Les anomalies de capacité.

Le dashboard est actualisé automatiquement toutes les 30 secondes.

## 13. Validation technique

| Composant | Validation |
|---|---|
| Producteur Python | 8 tests réussis |
| Transformations et agrégations Spark | 13 tests réussis |
| Stockage MongoDB | 4 tests réussis |
| Réception Kafka | Vérifiée |
| Exécution Spark | Vérifiée |
| Reprise sur checkpoint | Vérifiée |
| Alimentation MongoDB | Vérifiée |
| Dashboard | Vérifié |
| Total des tests automatisés | 25/25 |

Les preuves d'exécution sont disponibles dans le répertoire
docs/preuves/.

## 14. Conclusion

L'architecture mise en place couvre l'ensemble du cycle
de traitement des données Vélib' Métropole, depuis la collecte
des observations jusqu'à leur restitution interactive.

La combinaison de Kafka, Spark Structured Streaming et MongoDB
permet de séparer les responsabilités de collecte, de transport,
de traitement distribué et de stockage.

Docker Compose facilite le déploiement et la reproductibilité
de l'environnement.
