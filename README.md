# BikeFlow

Pipeline Big Data de **prévision de la demande et de rééquilibrage** des vélos en libre-service
Citi Bike (New York) — projet ENSIAS.

## Objectif

- **Temps réel** : flux GBFS (ou rejeu de l'historique) → Kafka → Spark Structured Streaming →
  état des stations et alertes dans MongoDB → tableau de bord Streamlit.
- **Lots** : trajets Citi Bike mensuels → lakehouse Delta Bronze / Silver / Gold, contrôles de
  qualité, orchestration Airflow.
- **Décision** : prévision de la demande à H+1 par station et tournées de rééquilibrage.

| Membre | Périmètre                                                                  | Dossiers                                   |
|--------|----------------------------------------------------------------------------|--------------------------------------------|
| M1     | Ingestion GBFS, producteur Kafka, rejeu                                    | `ingestion/`, `replay/`                    |
| M2     | Lakehouse Delta Bronze/Silver/Gold, qualité, Airflow, environnement Docker | `lakehouse/`, `airflow/`, `docker/`, `scripts/` |
| M3     | ML (prévision H+1), optimisation des tournées                              | `ml/`, `optimization/`                     |
| M4     | Spark Structured Streaming, MongoDB, dashboard Streamlit                   | `streaming/`, `dashboard/`                 |

Les formats échangés entre modules sont décrits dans [`contracts/`](contracts/README.md).

## Prérequis

- Docker ≥ 24 avec Docker Compose v2 (`docker compose version`), GNU Make, Bash, curl.
- GitHub Codespace **4 cœurs / 16 Go** recommandé (le profil `all` réserve au plus 9,5 Go).
- Pas besoin de Python, Java ou Spark sur l'hôte : tout tourne dans les conteneurs.

## Lancement pas à pas

```bash
cp .env.example .env          # 1. config locale (adapter HOST_UID/AIRFLOW_UID à `id -u` hors Codespace)
make up-streaming             # 2. démarrer un profil : streaming | spark | mongo | airflow | all
make smoke                    # 3. vérifier : OK / KO par service (SKIP = profil non démarré)
```

Autres commandes :

```bash
make help                     # liste des cibles
make ps                       # état des conteneurs
make logs S=kafka             # logs d'un service (sans S : tous)
make test                     # pytest dans l'image Spark
make bronze MONTH=202611      # CSV du mois → Delta Bronze (docs/lakehouse.md)
make silver MONTH=202611      # Bronze → silver.trips + rejets + rapport qualité
make station-mapping MONTH=202611   # régénère les tables des stations (reference/)
make vacuum                   # purge les versions Delta de plus de 7 jours
make airflow-password         # mot de passe du compte admin Airflow (généré au démarrage)
make down                     # tout arrêter (les volumes Kafka/Mongo/Postgres sont conservés)
docker compose exec spark python mon_job.py      # lancer un job PySpark/Delta
```

Le premier `make up-spark` construit l'image (≈ 2 min). Après une modification de
`requirements.txt` ou de `docker/spark/`, relancer `make build`.

## Services

| Service      | Port hôte | Accès depuis un conteneur | Profil              | Propriétaire | Mémoire max |
|--------------|-----------|---------------------------|---------------------|--------------|-------------|
| Kafka (KRaft, 1 broker) | 9092 | `kafka:29092`        | `streaming`, `all`  | M1           | 1 Go        |
| Spark (PySpark + Delta), Spark UI | 4040 | —            | `spark`, `all`      | M2           | 4 Go        |
| MongoDB      | 27017     | `mongo:27017`             | `mongo`, `all`      | M4           | 1 Go        |
| Airflow (UI) | 8090      | `airflow:8080`            | `airflow`, `all`    | M2           | 3 Go        |
| PostgreSQL (métadonnées Airflow) | non publié | `airflow-db:5432` | `airflow`, `all` | M2   | 512 Mo      |
| Streamlit (à venir) | 8501 (réservé) | —                  | —                   | M4           | —           |

- Depuis l'hôte, Kafka s'utilise sur `localhost:9092` ; depuis le conteneur Spark,
  `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` et `MONGO_URI` sont déjà définis.
- Le dépôt est monté dans le conteneur Spark sous `/opt/bikeflow` et `./data` sous
  `/opt/bikeflow/data` (Airflow : `/opt/airflow/data`).
- Delta Lake est activé par défaut dans toute `SparkSession` (`docker/spark/spark-defaults.conf`).
- Les ports sont modifiables dans `.env`. Le cluster des labs utilise aussi 9092 et 4040 :
  ne pas lancer les deux en même temps.
- Compte Airflow : `admin`, mot de passe via `make airflow-password`.

## Versions

| Composant            | Version                          | Origine                                  |
|----------------------|----------------------------------|------------------------------------------|
| Airflow              | `apache/airflow:3.3.2-python3.12` | identique au lab 7                     |
| PostgreSQL           | `postgres:16-alpine`             | identique au lab 7                       |
| kafka-python / pymongo | 3.0.12 / 4.10.1                | identiques au lab 6                      |
| Kafka                | `apache/kafka:3.9.2` (KRaft)     | dernière 3.x ; le cluster des labs utilise ZooKeeper |
| Spark / Delta        | PySpark 3.5.3 / delta-spark 3.2.1, Java 17, Python 3.12 | Delta 3.2.1 est compilé contre Spark 3.5.3 |
| MongoDB              | `mongo:8.0.40`                   | même version majeure qu'Atlas (labs) ; supportée par pymongo 4.10 |

Le détail des bibliothèques Python est dans `requirements.txt`.

## Source des données

Données Citi Bike (Lyft Bikes and Scooters, LLC), utilisées selon le
[Citi Bike Data License Agreement](https://citibikenyc.com/data-sharing-policy). Les données brutes ne sont pas versionnées
(`scripts/download_trips.py` les télécharge). Seuls de petits agrégats de test
(`contracts/samples/`) et la table des stations (`reference/`) figurent dans le dépôt. Projet académique non commercial, sans affiliation avec Lyft, Citigroup
ou Citi Bike, et non approuvé par eux.

## Conventions Git

- **Une branche par issue** : `m<n>/<numéro>-<description-courte>` (ex. `m2/2-squelette-depot`).
- **Pull request obligatoire** vers `main`, **relue et approuvée par le binôme** avant fusion ;
  `make smoke` et `make test` doivent passer.
- Un changement de format de données passe d'abord par une PR sur `contracts/`.
- **Ni données ni secrets dans git** : `data/`, `.env`, Parquet, CSV, `_delta_log`, checkpoints
  et logs sont ignorés (`.gitignore`). Seuls de petits fichiers fictifs sont permis dans
  `contracts/` et `tests/fixtures/`, plus la table `reference/station_mapping.csv`.
- Horodatages en UTC partout.
