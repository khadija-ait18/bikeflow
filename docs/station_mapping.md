# Table de correspondance des stations (trajets ↔ GBFS)

**Propriétaire :** M2. **Consommateurs :** M2 (Gold), M3 (capacités, coordonnées), M4 (carte).

| | |
|---|---|
| Table versionnée | [`reference/station_mapping.csv`](../reference/README.md) : identifiants et attributs GBFS, sans compte de trajets ; mois actuel : 202611 |
| Table locale | `data/reference/station_mapping_AAAAMM.csv` : toutes les colonnes ci-dessous, ignorée par git |
| Produites par | `make station-mapping MONTH=AAAAMM` (`scripts/make_station_mapping.py`, logique reprise du notebook 02, section 11) |
| Lecture | `lakehouse.stations.read_station_mapping()` (versionnée) ou `read_station_mapping(local_station_mapping(DATA_DIR, "202611"))` (locale) ; les identifiants restent en texte |
| Entrées | trajets du mois `AAAAMM` + instantané `data/raw/gbfs/station_information_latest.json` (`scripts/download_gbfs.py`) |
| Granularité | une ligne par identifiant de station vu dans les trajets du mois (départ ou arrivée) |
| Clé | `trip_station_id` |

## Quel champ GBFS ?

`station_information` contient deux identifiants : `station_id` (1 806 UUID et 714 grands
entiers, ex. `1929504694747056164`) et `short_name` (ex. `6140.05`). Sur les 2 448 identifiants
des trajets de novembre 2026 : **0** égal à un `station_id`, **2 433** égaux à un `short_name`.
⇒ **Les trajets utilisent le `short_name`.** Le `station_id` GBFS (utilisé par le flux temps réel
`station.status.v1` de M1) s'obtient par cette table.

## Colonnes

La table versionnée ne contient que `trip_station_id`, `match_method`, `gbfs_station_id`,
`gbfs_short_name`, `gbfs_name`, `gbfs_lat`, `gbfs_lon`, `gbfs_capacity`, `source_month` et
`gbfs_last_updated`. Tout ce qui est calculé à partir des trajets reste dans la table locale : le
dépôt est public et les données de trajets ne sont pas redistribuées.

| Colonne | Sens |
|---|---|
| `trip_station_id` | identifiant normalisé des trajets (texte, trim) = `station_id` de `silver.trips` / `gold.hourly` |
| `trip_station_name` | nom dans les trajets |
| `station_kind` | `nyc`, `jersey_city` (`JC…`), `hoboken` (`HB…`), `internal` (`SYS…`, `Shop Morgan`, `1234.56`) |
| `matched`, `match_method` | apparié ? `short_name` (égalité exacte) ou `name` (repli : nom identique, espaces ignorés) ; vide sinon |
| `gbfs_station_id`, `gbfs_short_name`, `gbfs_name`, `gbfs_lat`, `gbfs_lon`, `gbfs_capacity`, `gbfs_region_id` | fiche GBFS appariée |
| `name_equal` | nom des trajets = nom GBFS |
| `trip_lat_median`, `trip_lng_median` | position médiane des départs (à défaut des arrivées) |
| `distance_m` | distance entre cette position et la position GBFS |
| `nearest_gbfs_short_name`, `nearest_gbfs_name`, `nearest_distance_m` | pour les non-appariés seulement : station GBFS la plus proche (**indice, pas une correspondance**) |
| `n_departures`, `n_arrivals`, `n_trips` | volume du mois |
| `source_month`, `gbfs_last_updated` | traçabilité |

## Résultats (novembre 2026, GBFS du 21/12/2026 17:50 UTC, 2 520 stations)

| Mesure | Valeur |
|---|---|
| Identifiants appariés par `short_name` exact | **2 433 / 2 448 = 99,39 %** |
| + repli par nom | 2 436 / 2 448 = 99,51 % |
| Stations publiques NYC appariées | 2 381 / 2 388 = 99,71 % |
| Extrémités de trajets appariées (pondéré, exact) | 7 424 918 / 7 445 301 = **99,73 %** |
| Jersey City / Hoboken | 30/30 et 25/25 appariées |
| Noms différents parmi les appariés | 0 |
| Distance position trajets ↔ GBFS | médiane 0 m, max 32,9 m (aucune > 200 m) |
| Stations GBFS sans trajet ce mois | 87 (dont 11 avec `capacity = 0` ; probablement nouvelles, déplacées ou fermées en novembre) |

### Identifiants appariés seulement par le nom

Suffixe `_` absent de GBFS, la station de base existe avec le même nom (et 0 m d'écart) :
`5308.04_` → `5308.04`, `6517.08_` → `6517.08`, `6569.09_` → `6569.09`. Attention : `5303.06_`
existe **aussi** dans GBFS à côté de `5303.06` ; le suffixe désigne donc une entité GBFS
distincte (extension de station) et ne doit pas être supprimé à la normalisation.

### Identifiants sans correspondance (12)

| Identifiant | Nom | Type | Trajets | Plus proche dans GBFS | Distance |
|---|---|---|---|---|---|
| 6322.01 | E 33 St & 5 Ave | nyc | 9 655 | 6322.05 E 32 St & 5 Ave | 67 m |
| 4116.09 | Washington Ave & Park Pl | nyc | 5 199 | 4116.03 Park Pl & Washington Ave | 27 m |
| 7774.02 | Adam Clayton Powell Blvd & W 130 St | nyc | 1 845 | 7774.13 | 115 m |
| 3776.10 | McKeever Pl & Sullivan Pl | nyc | 982 | 3736.02 | 148 m |
| 5137.12 | Gold St & Frankfort St | nyc | 892 | 5137.13 | 78 m |
| 5883.08 | Review Ave & Greenpoint Ave | nyc | 354 | 5883.06 | 24 m |
| 5854.10 | Stuyvesant Walk & 1 Ave Loop | nyc | 184 | 5854.09 | 210 m |
| SYS016 | Morgan Bike Mechanics | internal | 446 | — | — |
| SYS033 | Pier 40 X2 | internal | 91 | — | — |
| 1234.56 | Morgan HCT Charging | internal | 78 | — | — |
| SYS038 | Morgan Loading Docks | internal | 62 | — | — |
| Shop Morgan | Shop Morgan | internal | 9 | — | — |

Les 7 stations publiques ont probablement été déplacées ou renumérotées entre novembre et le
21 décembre (même préfixe, quelques dizaines de mètres). **Elles ne sont pas réaffectées
automatiquement** : décision à prendre au J2 avec M3 (les garder sous leur identifiant
historique dans Gold — c'est le choix par défaut — ou les fusionner avec la station voisine).

## Limites et suite

- Un seul instantané GBFS, postérieur d'un mois aux trajets : pour l'historique, conserver un
  instantané daté par mois (le script les horodate déjà) et apparier chaque mois à l'instantané
  le plus proche.
- Le fichier versionné ne contient qu'un mois : `make station-mapping` le remplace, et git garde les
  versions précédentes.
- La table est recalculée à chaque mois ; Gold ne dépend que de `trip_station_id`, la table sert
  à enrichir (capacité, UUID, coordonnées).
