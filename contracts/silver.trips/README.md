# Contrat `silver.trips` — table Delta Silver des trajets

| | |
|---|---|
| **Propriétaire (producteur)** | M2 |
| **Consommateurs** | M2 (construction de `gold.hourly`), M3 (analyses, rejeu) |
| **Source** | CSV mensuels Citi Bike NYC (`AAAAMM-citibike-tripdata.zip`), via Bronze |
| **Emplacement** | `data/lakehouse/silver/trips` (Delta) ; rejets : `data/lakehouse/silver/trips_rejected` |
| **Fréquence** | un chargement par mois publié (≈ 3,7 M lignes pour novembre 2026) |
| **Clé unique** | `trip_id` |
| **Partitionnement** | `start_date` (date UTC de `start_time`). Filtrer sur `start_date` pour ne lire que les jours utiles. Le mois d'un fichier est celui de New York : novembre 2026 couvre 31 dates UTC, du 1ᵉʳ novembre au 1ᵉʳ décembre. |
| **Schéma** | [`schema.json`](schema.json) (JSON Schema 2020-12), miroir Spark : `lakehouse/schemas.py` (`SILVER_TRIPS`) |
| **Transformation** | `lakehouse/silver/trips_transform.py` (`to_silver`, `quality_issues`) ; job : `lakehouse/silver/build_trips.py` |

Fichiers : `valid.json` (accepté), `invalid.json` (rejeté, raisons dans `$comment`),
`sample.jsonl` (20 trajets **fictifs** sur de vraies stations : arrivée et départ hors station,
trajet pendant l'heure répétée du 1ᵉʳ novembre).

## Champs

| Champ | Type Delta | Null | Sens et origine |
|---|---|---|---|
| `trip_id` | string | non | `ride_id` du CSV, **en texte** (13 à 19 chiffres depuis 2025 ; ne jamais le convertir en nombre). |
| `rideable_type` | string | non | `classic_bike`, `electric_bike` (`docked_bike` dans les fichiers ≤ 2023). |
| `start_time` | timestamp (UTC) | non | `started_at` converti de l'heure locale `America/New_York` en UTC. |
| `end_time` | timestamp (UTC) | non | `ended_at`, même conversion, avec la correction DST ci-dessous. |
| `start_station_id` | string | **oui** | Identifiant normalisé (voir ci-dessous). Null : départ hors station (vélo électrique). |
| `end_station_id` | string | **oui** | Null : arrivée hors station, vélo perdu ou non rendu. |
| `start_lat`, `start_lng` | double | **oui** | Position de départ (WGS 84). Null quand `start_station_id` est null et sans GPS. |
| `end_lat`, `end_lng` | double | **oui** | Position d'arrivée. Null pour les vélos non rendus. |
| `member_casual` | string | non | `member` (abonné) ou `casual` (occasionnel). Catégorie, pas une personne. |
| `duration_s` | long | non | `end_time − start_time`, en secondes arrondies. |
| `ingest_date` | date | non | Date UTC du chargement Silver. |
| `start_date` | date | non | Date **UTC** de `start_time` ; colonne de partitionnement. Ce n'est pas la date locale : un départ à 20 h à New York (EST) porte la date du lendemain. |

En JSON (exemples, échanges) : horodatages ISO 8601 avec `Z`, `ingest_date` et `start_date` en `AAAA-MM-JJ`.

## Identifiants de station normalisés

- L'identifiant des trajets est le **`short_name`** GBFS (`station_information`), **pas** le
  `station_id` GBFS (UUID ou grand entier) : 0 correspondance sur `station_id`, 99,4 % sur
  `short_name` (voir `docs/station_mapping.md`).
- Normalisation : texte, `trim`, chaîne vide → null. **Aucune autre modification** :
  `6131.1` (et non `6131.10`), `5303.06_` (le suffixe `_` existe aussi dans GBFS), `JC013`,
  `HB101` (Jersey City / Hoboken), `SYS016` (atelier interne) sont gardés tels quels.
- Le passage vers l'identifiant GBFS (`station_id` UUID, capacité, coordonnées officielles) se
  fait avec la table de référence [`reference/station_mapping.csv`](../../reference/README.md).

## Fuseau horaire

Les CSV donnent l'**heure locale de New York sans décalage** (vérifié : pointes à 8 h et 17 h ;
durées négatives d'environ −1 h le 1ᵉʳ novembre à 01 h, heure répétée du passage à l'heure d'hiver).
Conversion : `to_utc_timestamp(to_timestamp(x), 'America/New_York')`. Spark place une heure
ambiguë dans le **premier** passage (EDT). Correction : si `end_time < start_time` et que
`ended_at` tombe dans l'heure ambiguë, `end_time += 1 h` (l'arrivée était dans le second passage,
EST). Limite connue : un trajet entièrement dans le second passage reste décalé d'une heure
(indétectable, ≤ 1 h par an). L'heure inexistante de mars (02:00–02:59) n'apparaît pas dans les
données de novembre ; à vérifier sur un mois de mars.

## Règles de qualité

Lignes **rejetées** (écrites en quarantaine, pas dans Silver) — codes de `quality_issues()` :

| Code | Règle | Nov. 2026 |
|---|---|---|
| `TRIP_ID_NULL` | `trip_id` absent | 0 |
| `TIME_NULL` | `start_time` ou `end_time` absent ou illisible | 0 |
| `DURATION_NEGATIVE` | `duration_s < 0` après correction DST | 0 (1 137 avant correction) |
| `DURATION_GT_24H` | `duration_s > 86 400` (vélos non rendus, clôturés vers 25 h) | 824 |
| `RIDEABLE_TYPE_INVALID` | hors enum | 0 |
| `MEMBER_CASUAL_INVALID` | hors enum | 0 |
| `COORD_OUT_OF_RANGE` | latitude ∉ [40,4 ; 41,1] ou longitude ∉ [−74,4 ; −73,6] | 0 |

Autres règles :

- **Unicité** : un seul enregistrement par `trip_id` (0 doublon observé). Chargement par
  `MERGE` sur `trip_id` : relancer un mois ne crée pas de doublon. Un trajet retiré d'une archive
  republiée, ou devenu non conforme, est supprimé de la table.
- **Cohérence** : `end_time ≥ start_time` et `duration_s = round(end_time − start_time)`.
- **Conservées mais signalées** (comptées dans le rapport qualité) : stations nulles (0,05 % au
  départ, 0,33 % à l'arrivée), durées < 60 s (1 trajet), stations internes `SYS*`,
  `Shop Morgan`, `1234.56` (exclues de `gold.hourly`).
- Seuil de rejet global : si plus de 1 % des lignes d'un mois sont rejetées, le chargement
  échoue avant toute écriture dans Silver (seuil à confirmer sur d'autres mois).

## Données personnelles (loi 09-08)

Aucun identifiant de personne : pas de nom, d'identifiant d'abonné, de carte, d'âge ni de genre
(supprimés par Citi Bike depuis 2021). `trip_id` identifie un trajet. Les coordonnées précises
des trajets hors station sont un risque résiduel de réidentification : elles ne sortent pas de
Silver (Gold agrège par station et par heure).
