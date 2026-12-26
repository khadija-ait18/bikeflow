# `scripts/`

**Propriétaire :** M2

**Rôle :** Scripts utilitaires (smoke test, initialisation). `smoke_test.sh` vérifie Kafka, Spark/Delta, MongoDB et Airflow.

| Script | Rôle |
|---|---|
| `download_trips.py AAAAMM` | Télécharge et décompresse un mois de trajets NYC dans `data/raw/trips/AAAAMM/`, écrit `manifest.json` (URL, date, taille, sha256, CSV, licence). Bibliothèque standard seulement. |
| `download_gbfs.py` | Instantané horodaté de `station_information` (URL lue dans `gbfs.json`) dans `data/raw/gbfs/`. |
| `make_station_mapping.py --month AAAAMM` | Tables de correspondance des stations : `reference/station_mapping.csv` (versionnée, sans compte de trajets) et `data/reference/station_mapping_AAAAMM.csv` (locale, avec les comptes). Lancé par `make station-mapping MONTH=AAAAMM`. |
| `make_gold_hourly_sample.py` | Échantillon `gold.hourly` (5 stations × 14 jours, vrais trajets) dans `contracts/samples/`. À lancer dans le conteneur Spark. |
