# `reference/`

**Propriétaire :** M2. **Consommateurs :** M1 (rejeu), M2 (Gold), M3 (capacités, coordonnées), M4 (carte).

**Rôle :** Petites tables de référence partagées par git, contrairement à `data/`, qui est ignoré.

## `station_mapping.csv`

Correspondance entre les identifiants de station des trajets et ceux du flux GBFS, avec les
attributs GBFS des stations. **Aucun compte de trajets.** Clé : `trip_station_id`.

| | |
|---|---|
| Mois | **novembre 2026** (`source_month` = `202611`) : stations vues dans les trajets de ce mois |
| Instantané GBFS | 21/12/2026 17:50 UTC (`gbfs_last_updated`) |
| Générée le | 26/12/2026 |
| Taille | 2 448 lignes, 0,34 Mo (limite : 1 Mo, vérifiée par `tests/test_station_mapping.py`) |
| Script | `scripts/make_station_mapping.py` |

### Colonnes

| Colonne | Type | Sens |
|---|---|---|
| `trip_station_id` | texte | Identifiant dans les trajets, `silver.trips` et `gold.hourly` |
| `match_method` | texte | `short_name` (identifiant exact), `name` (nom identique) ou vide (12 stations sans correspondance) |
| `gbfs_station_id` | texte | `station_id` GBFS, celui de `station.status.v1` |
| `gbfs_short_name`, `gbfs_name` | texte | Identifiant court et nom GBFS |
| `gbfs_lat`, `gbfs_lon` | décimal | Position GBFS |
| `gbfs_capacity` | entier | Capacité de la station |
| `source_month`, `gbfs_last_updated` | texte | Mois des trajets et date de l'instantané GBFS |

Les colonnes `gbfs_*` sont vides quand `match_method` l'est. Les comptes de trajets et les autres
mesures restent dans `data/reference/station_mapping_AAAAMM.csv`, ignoré par git et produit par la
même commande. Détail : [`docs/station_mapping.md`](../docs/station_mapping.md).

### Cardinalité et règle de jointure

| Mesure (novembre 2026) | Valeur |
|---|---|
| Identifiants historiques (`trip_station_id`), tous uniques | 2 448 |
| … avec une station GBFS | 2 436 (2 433 par `short_name`, 3 par `name`) |
| … sans correspondance | 12 (7 stations publiques, 5 internes absentes de Gold) |
| Stations GBFS distinctes | 2 433 |
| Identifiant historique → plusieurs stations GBFS | **0** |
| Station GBFS ← plusieurs identifiants historiques | **3**, avec 2 identifiants chacune |

| Identifiants historiques | Station GBFS |
|---|---|
| `5308.04`, `5308.04_` | Metropolitan Ave & Bedford Ave |
| `6517.08`, `6517.08_` | W 42 St & 6 Ave |
| `6569.09`, `6569.09_` | W 35 St & 9 Ave |

**Statut : validé par M4 (26/12/2026).**

**Règle :** `trip_station_id` est la seule clé unique. `gbfs_station_id` et `gbfs_short_name` se
répètent : il faut donc agréger Gold par `gbfs_station_id` **avant** de le joindre à MongoDB. Ne pas
retirer le suffixe `_` soi-même : `5303.06` et `5303.06_` sont deux stations GBFS différentes. Règle
complète : [`contracts/README.md`](../contracts/README.md#règle-de-jointure-des-stations).

```python
m = read_station_mapping()[["trip_station_id", "gbfs_station_id"]]
g = gold.merge(m, left_on="station_id", right_on="trip_station_id", how="left", validate="many_to_one")
# sans correspondance : garder l'identifiant historique (groupby supprimerait les clés nulles)
g["station_key"] = g["gbfs_station_id"].fillna(g["station_id"])
par_station = g.groupby(["station_key", "hour_start"], as_index=False)[["departures", "arrivals"]].sum()
# puis joindre station_state (une seule source) sur station_key = station_id
```

`tests/test_station_mapping.py` vérifie ces unicités à chaque régénération de la table.

### Lire le fichier

Lire les identifiants **en texte** : comme nombre, `6131.10` devient `6131.1` et la jointure échoue.

```python
from lakehouse.stations import read_station_mapping
stations = read_station_mapping()      # DataFrame pandas, identifiants en texte
```

### Régénérer

```bash
python scripts/download_trips.py 202611   # trajets du mois
python scripts/download_gbfs.py           # nouvel instantané GBFS
make station-mapping MONTH=202611
```

La commande remplace ce fichier et la table locale du mois. Elle utilise le **dernier** instantané GBFS téléchargé : un nouvel
instantané peut changer des correspondances et des capacités. Relire le `git diff`, puis mettre à
jour le tableau ci-dessus et `docs/station_mapping.md`.

### Source et licence

**Source : Citi Bike / Lyft** (Lyft Bikes and Scooters, LLC).

- **Attributs des stations :** flux GBFS public `station_information` de Citi Bike, opéré par Lyft.
  Son flux `system_information` n'indique aucune licence (vérifié le 26/12/2026).
- **Identifiants des trajets :** [Citi Bike System Data](https://citibikenyc.com/system-data), selon
  le [Citi Bike Data License Agreement](https://citibikenyc.com/data-sharing-policy).

**Les données de trajets ne sont pas redistribuées ici** : ni trajets, ni comptes, ni mesures
calculées à partir d'eux. Seule la liste des identifiants de station vus dans le mois en provient.
Chacun télécharge les trajets à la source avec `scripts/download_trips.py`.

L'accord interdit de publier les données comme jeu de données autonome (clause 2(b)). Il ne
mentionne pas GBFS ; par prudence, nous appliquons les mêmes conditions : usage académique non
commercial, ne pas republier ce fichier seul. BikeFlow n'est ni affilié à Lyft, Citigroup ou Citi
Bike, ni approuvé par eux (clause 2(g)). Aucune donnée personnelle.
