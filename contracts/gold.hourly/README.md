# Contrat `gold.hourly` — départs et arrivées par station et par heure

| | |
|---|---|
| **Propriétaire (producteur)** | M2 |
| **Consommateurs** | M3 (prévision H+1, référence historique), M4 (dashboard) |
| **Source** | `silver.trips` (lignes conformes) + météo Open-Meteo (à joindre) |
| **Emplacement** | `data/lakehouse/gold/hourly` (Delta) |
| **Fréquence** | recalculé après chaque chargement mensuel de `silver.trips` |
| **Clé unique** | (`station_id`, `hour_start`) |
| **Partitionnement** | `hour_date` (date UTC de `hour_start`), environ 59 000 lignes par jour. Filtrer sur `hour_date` pour ne lire que les jours utiles. |
| **Schéma** | [`schema.json`](schema.json), miroir Spark : `lakehouse/schemas.py` (`GOLD_HOURLY`) |
| **Transformation** | `lakehouse/gold/hourly_transform.py` (`build_hourly`) |

Fichiers : `valid.json`, `invalid.json` (raisons dans `$comment`), `sample.jsonl` (24 lignes : une
station, un jour). Échantillon plus large pour M3 : [`../samples/`](../samples/README.md)
(5 stations × 14 jours, Parquet et CSV).

## Champs

| Champ | Type Delta | Null | Sens |
|---|---|---|---|
| `station_id` | string | non | Identifiant normalisé de `silver.trips` (= `short_name` GBFS). |
| `hour_start` | timestamp (UTC) | non | Début de l'heure, tronqué. L'heure couvre `[hour_start, hour_start + 1 h[`. |
| `hour_local` | string | non | Même instant à New York, ISO 8601 **avec décalage** (`2026-11-09T08:00:00-05:00`). Le décalage distingue les deux « 01:00 » du passage à l'heure d'hiver. Pour des variables calendaires (heure, jour de semaine). |
| `departures` | long | non | Nombre de trajets dont `start_station_id = station_id` et `date_trunc('hour', start_time) = hour_start`. |
| `arrivals` | long | non | Idem avec `end_station_id` et `end_time`. |
| `temperature` | double | oui | °C à 2 m (Open-Meteo, `temperature_2m`). **Null tant que la météo n'est pas jointe.** |
| `precipitation` | double | oui | mm sur l'heure (Open-Meteo). **Null tant que la météo n'est pas jointe.** |
| `departures_lag_1h`, `_24h`, `_168h` | long | oui | `departures` de la même station à `hour_start − 1 h / 24 h / 168 h`. |
| `arrivals_lag_1h`, `_24h`, `_168h` | long | oui | Idem pour `arrivals`. |
| `hour_date` | date | non | Date **UTC** de `hour_start` ; colonne de partitionnement. Pour le jour calendaire à New York, utiliser `hour_local`. |

## Règles

- **Grille dense** : une ligne pour **chaque** station du périmètre et **chaque** heure de la
  période, avec 0 quand il n'y a aucun trajet. Sans cela, un « lag 1 h » pourrait sauter une
  heure vide.
- **Lags en heures UTC réelles** : `lag_24h` est l'instant 24 h plus tôt, donc la même heure
  locale la veille sauf le jour du changement d'heure (décalage d'une heure ce jour-là).
- Un lag est **null** si l'heure décalée est avant le début de l'historique chargé
  (les 168 premières heures pour `_168h`). Les modèles doivent l'ignorer ou l'exclure, pas le
  remplacer par 0.
- **Périmètre des stations** : stations publiques présentes dans `silver.trips`
  (`station_kind` ∈ {nyc, jersey_city, hoboken} dans la table de correspondance) ; les stations
  internes (`SYS*`, `Shop Morgan`, `1234.56`) sont exclues. Trajets sans station : non comptés.
- **Prévention des fuites** (cf. `docs/problem_statement.md`) : les lags ne contiennent que du
  passé. La météo jointe ici est **observée** ; pour une prévision H+1, M3 doit utiliser une
  prévision disponible à l'heure de décision.
- Bornes du mois : un trajet commencé le dernier jour et fini le mois suivant compte comme
  arrivée dans l'heure suivante ; les arrivées de trajets commencés le mois précédent manquent
  dans les premières heures d'un mois chargé seul.
- Contrôles : `departures ≥ 0`, `arrivals ≥ 0`, unicité de la clé, `Σ departures` =
  nombre de trajets conformes avec station de départ dans le périmètre et la période.
