# Analyse de l'API Vélib' Métropole

## 1. Présentation

L'API publique Vélib' Métropole utilise le standard GBFS
(General Bikeshare Feed Specification).

Elle fournit des données relatives à la disponibilité des vélos,
aux places libres et aux caractéristiques des stations.

Les données collectées représentent des observations successives
de l'état du réseau et non des événements individuels de location
ou de restitution.

## 2. Sources de données

### 2.1. Station Status

Endpoint :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json

Cette ressource fournit les informations dynamiques des stations :

- Nombre de vélos disponibles.
- Nombre de places libres.
- Nombre de vélos mécaniques et électriques.
- État opérationnel des stations.
- Date du dernier état déclaré.

### 2.2. Station Information

Endpoint :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json

Cette ressource fournit les informations descriptives :

- Identifiant de la station.
- Nom de la station.
- Coordonnées géographiques.
- Capacité déclarée.
- Code de la station.

## 3. Analyse de la structure JSON

Les observations sont accessibles dans le tableau `data.stations`.

Lors de l'analyse initiale, les deux ressources contenaient
1 525 stations.

### 3.1. Exemple de station_status

Exemple observé lors de la collecte :

```json
{
    "station_id": 213688169,
    "num_bikes_available": 23,
    "numBikesAvailable": 23,
    "num_bikes_available_types": [
        {"mechanical": 4},
        {"ebike": 19}
    ],
    "num_docks_available": 12,
    "numDocksAvailable": 12,
    "is_installed": 1,
    "is_returning": 1,
    "is_renting": 1,
    "last_reported": 1797244132,
    "stationCode": "16107",
    "station_opening_hours": null
}
```

### 3.2. Exemple de station_information

```json
{
    "station_id": 213688169,
    "stationCode": "16107",
    "name": "Benjamin Godard - Victor Hugo",
    "lat": 48.865983,
    "lon": 2.275725,
    "capacity": 35,
    "station_opening_hours": null
}
```

## 4. Dictionnaire des données

| Champ source | Type | Description |
|---|---|---|
| station_id | Entier | Identifiant unique de la station |
| stationCode | Chaîne | Code de la station |
| name | Chaîne | Nom de la station |
| lat | Décimal | Latitude |
| lon | Décimal | Longitude |
| capacity | Entier | Capacité déclarée |
| num_bikes_available | Entier | Nombre de vélos disponibles |
| num_docks_available | Entier | Nombre de places libres |
| mechanical | Entier | Nombre de vélos mécaniques |
| ebike | Entier | Nombre de vélos électriques |
| is_installed | Entier | État d'installation |
| is_renting | Entier | Autorisation de location |
| is_returning | Entier | Autorisation de restitution |
| last_reported | Timestamp Unix | Dernier état déclaré par la source |
| station_opening_hours | Nullable | Horaires d'ouverture |

## 5. Normalisation des observations

Le producteur Python transforme les données reçues avant
leur publication dans Kafka.

Les principales transformations sont :

- Conversion de station_id en chaîne de caractères.
- Renommage de stationCode en station_code.
- Extraction du nombre de vélos mécaniques.
- Extraction du nombre de vélos électriques.
- Conservation des informations opérationnelles.
- Ajout du timestamp collected_at en UTC.

### Exemple de message Kafka normalisé

```json
{
    "station_id": "213688169",
    "station_code": "16107",
    "num_bikes_available": 23,
    "num_docks_available": 12,
    "mechanical_bikes": 4,
    "electric_bikes": 19,
    "is_installed": 1,
    "is_renting": 1,
    "is_returning": 1,
    "last_reported": 1797244132,
    "collected_at": "2026-12-15T12:00:00+00:00"
}
```

Le champ collected_at présenté dans cet exemple est illustratif.

## 6. Stratégie de collecte

Le producteur interroge périodiquement station_status.json.

| Paramètre | Valeur |
|---|---|
| Protocole | HTTPS |
| Méthode HTTP | GET |
| Fréquence de collecte par défaut | 60 secondes |
| Timeout HTTP | 15 secondes |
| Format | JSON |
| Topic Kafka | velib-stations |
| Clé Kafka | station_id |
| Encodage | UTF-8 |

Chaque station est publiée sous la forme d'un message Kafka.

L'utilisation de station_id comme clé permet de conserver
les observations d'une même station dans une même partition
tant que le partitionnement reste inchangé.

## 7. Gestion des timestamps

Deux timestamps sont utilisés dans le pipeline.

### last_reported

Timestamp Unix fourni par l'API Vélib'.

Il représente la date du dernier état déclaré par la source.

### collected_at

Timestamp UTC ajouté par le producteur Python.

Il représente la date à laquelle les données ont été collectées.

Cette distinction permet de mesurer l'ancienneté des données
et de construire les fenêtres temporelles Spark.

L'ancienneté est calculée selon la formule :

```text
data_age_seconds = collected_at - last_reported_at
```

Les fenêtres temporelles de cinq minutes utilisent collected_at.

## 8. Enrichissement des observations

Les informations descriptives sont téléchargées depuis
station_information.json et stockées localement dans :

```text
data/station_information.json
```

Spark réalise une jointure gauche sur station_id entre
les observations dynamiques et les informations descriptives.

Les champs ajoutés sont :

- station_name
- latitude
- longitude
- capacity

La jointure gauche permet de conserver les observations même
lorsque certaines informations descriptives sont absentes.

Une jointure broadcast est utilisée pour distribuer
les informations descriptives aux exécutants Spark.

## 9. Gestion de la qualité des données

### 9.1. Valeurs manquantes

Les champs facultatifs absents sont conservés avec une valeur NULL.

Les observations sans identifiant valide, sans date de collecte
ou sans compteurs de disponibilité valides sont filtrées.

Aucune donnée source manquante n'est remplacée par une valeur inventée.

### 9.2. Valeurs négatives

Les observations contenant un nombre négatif de vélos
ou de places disponibles sont rejetées.

Les valeurs négatives des compteurs facultatifs sont remplacées
par NULL.

### 9.3. États opérationnels

Les champs is_installed, is_renting et is_returning
doivent contenir une valeur égale à 0 ou 1.

Les autres valeurs sont considérées comme invalides.

### 9.4. Déduplication

La déduplication repose sur la combinaison suivante :

```text
station_id + collected_at
```

Un watermark de dix minutes est utilisé pour gérer
l'état du traitement streaming.

### 9.5. Anomalies de capacité

Une anomalie est détectée lorsque le nombre de vélos disponibles
dépasse la capacité déclarée de la station.

```text
capacity_anomaly = available_bikes > capacity
```

Dans cette situation :

- Les données sources sont conservées.
- L'anomalie est signalée.
- Le taux d'occupation est défini à NULL.
- Le dashboard affiche un avertissement.

## 10. Gestion des erreurs

Le producteur prend en charge :

- Les erreurs HTTP.
- Les erreurs de connexion réseau.
- Les dépassements du délai de réponse.
- Les réponses JSON invalides.
- Les structures de données incorrectes.
- Les erreurs de publication Kafka.

Les erreurs sont enregistrées dans les logs.

Le producteur poursuit ses tentatives de collecte
lors des cycles suivants.

## 11. Exploitation analytique

Les données collectées permettent de calculer :

- Le nombre total de vélos disponibles.
- Le nombre total de places libres.
- Le nombre de stations vides.
- Le nombre de stations presque vides.
- Le nombre de stations pleines.
- Le nombre de stations presque pleines.
- Le nombre de stations opérationnelles.
- La répartition des vélos mécaniques et électriques.
- Le taux d'occupation des stations.
- Les anomalies de capacité.
- Les tendances temporelles par station.

Les résultats sont enregistrés dans MongoDB puis exploités
par le dashboard Streamlit.

## 12. Résultats expérimentaux

Résultats relevés le 15 décembre 2026 :

| Indicateur | Valeur |
|---|---:|
| Stations enregistrées | 1 525 |
| Observations historiques | 301 950 |
| Documents d'agrégation | 51 850 |
| Anomalies de capacité détectées | 10 |
| Taux d'occupation supérieurs à 100 % | 0 |

Ces résultats correspondent à un instant donné
et évoluent avec les nouvelles collectes.

## 13. Conclusion

L'exploitation des ressources GBFS permet de construire
un pipeline distribué de suivi du réseau Vélib' Métropole.

La combinaison des données dynamiques et descriptives permet
d'analyser la disponibilité des vélos, la saturation des stations,
leur répartition géographique et leur évolution temporelle.

L'intégration de Kafka, Spark Structured Streaming et MongoDB
assure le transport, le traitement et la persistance des observations.

Le dashboard Streamlit restitue les résultats sous une forme
interactive et actualisée.

## 14. Références

- API publique Vélib' Métropole.
- Standard General Bikeshare Feed Specification (GBFS).
- Cahier des charges CESI — Vélib' Real-Time Analytics.
- Support de cours INF103 — Traitement distribué.
