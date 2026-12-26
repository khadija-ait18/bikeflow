# `contracts/` — contrats d'interface

**Propriétaire :** tous (chaque contrat a un propriétaire, coordination : M2)

**Rôle :** décrire le format de chaque donnée échangée entre deux modules (message Kafka,
table Delta, collection MongoDB) **avant** de coder producteur et consommateur. Un module ne
lit que ce qui est décrit ici ; tout changement de format passe par une PR sur ce dossier,
relue par le propriétaire **et** par les consommateurs.

## État des contrats

Le dossier `contracts/` est la référence commune pour les formats échangés. Le statut « publié » indique que le schéma est intégré à `main`. Les tests d’intégration des services sont distincts des tests de schéma.

| Contrat              | Type                 | Propriétaire (producteur) | Consommateurs     | Statut   |
|----------------------|----------------------|---------------------------|-------------------|----------|
| `station.status.v1`  | topic Kafka          | M1                        | M4, M2 (Bronze)   | [Publié (PR #13)](station.status.v1/README.md) |
| `silver.trips`       | table Delta (Silver) | M2                        | M2 (Gold), M3     | [Publié (PR #20 fusionnée)](silver.trips/README.md) |
| `gold.hourly`        | table Delta (Gold)   | M2                        | M3, M4            | [Publié (PR #20 fusionnée)](gold.hourly/README.md) |
| `gold.hourly.export` | dossier Parquet      | M2 (DAG Airflow, export)  | M4 (dashboard)    | [Validé par M4 (26/12/2026)](gold.hourly.export/README.md) |
| `gold.predictions`   | table Delta (Gold)   | M3                        | M3 (tournées), M4 | à écrire |
| `gold.routes`        | table Delta (Gold)   | M3                        | M4                | à écrire |
| `station_state`      | collection MongoDB   | M4                        | M4 (dashboard)    | [Publié (PR #26)](station_state/README.md) |
| `alerts`             | collection MongoDB   | M4                        | M4 (dashboard)    | [Publié (PR #26)](alerts/README.md) |
| `rejected_events`    | collection MongoDB   | M4                        | M4 (diagnostic)   | [Publié (PR #26)](rejected_events/README.md) |

## Règle de jointure des stations

**Statut : validé par M4 (26/12/2026).**

Gold et MongoDB n'utilisent pas le même identifiant :

| Donnée | `station_id` contient |
|---|---|
| `silver.trips`, `gold.hourly` et son export | l'identifiant historique des trajets (`trip_station_id`) |
| `station.status.v1`, `station_state`, `alerts` | le `station_id` GBFS (`gbfs_station_id`), en direct comme en rejeu |

La table [`reference/station_mapping.csv`](../reference/README.md) fait le lien. **Règle commune :**

1. Joindre Gold à la table sur `gold.station_id = trip_station_id`, en jointure gauche. Cette clé
   est unique : la jointure n'ajoute aucune ligne. Ne pas joindre sur `gbfs_short_name`.
2. **Agréger avant de joindre MongoDB**, par (`gbfs_station_id`, `hour_start`), car plusieurs
   identifiants historiques peuvent désigner la même station GBFS. Sommer `departures`, `arrivals`
   et leurs lags ; garder une seule valeur de `temperature` et `precipitation`, sans les sommer.
3. Sans `gbfs_station_id`, garder la station sous son identifiant historique, sans état temps réel.
4. Côté MongoDB, filtrer sur une seule `source` (`live` ou `replay`) : `station_state` a un
   document par (`source`, `station_id`).

M2 ne fusionne rien dans Gold, qui garde les identifiants historiques. L'agrégation est faite par
le consommateur. Chiffres et exemple : [`reference/README.md`](../reference/README.md#cardinalité-et-règle-de-jointure).

## Convention

Un dossier par contrat, nommé comme le contrat :

```
contracts/<nom_du_contrat>/
├── schema.json         # JSON Schema (draft 2020-12) : types, champs requis, bornes, enums
├── valid.json          # un exemple qui DOIT être accepté par le schéma
├── invalid.json        # un exemple qui DOIT être rejeté (et pourquoi, dans "$comment")
├── sample.jsonl        # petit fichier fictif (≤ 50 lignes, ou sample.csv) pour les tests
└── README.md           # sens métier des champs, clé, partitionnement, fréquence, propriétaire
```

Exception : `gold.hourly.export` n'a qu'un README, car il réutilise le schéma et les exemples de `gold.hourly`.

Règles :

- **Horodatages en UTC**, ISO 8601 avec suffixe `Z` (`2026-12-21T14:00:00Z`) dans les messages
  et fichiers JSON ; type `timestamp` UTC dans Delta (`spark.sql.session.timeZone=UTC`) ;
  `Date` BSON dans MongoDB. Jamais d'heure locale de New York sans conversion explicite.
- **Versionner** : un changement incompatible crée un nouveau contrat (`station.status.v2`),
  l'ancien reste servi le temps de la migration.
- Nommage des champs en `snake_case` ; identifiants de station en chaîne (`station_id`).
- Pour les tables Delta : préciser la clé fonctionnelle (unicité, pour l'idempotence) et les
  colonnes de partitionnement dans le README du contrat.
- Les fichiers fictifs ne contiennent **aucune donnée réelle** ni donnée personnelle (loi 09-08).
- Les tests (`tests/`) valideront `valid.json` (accepté) et `invalid.json` (rejeté) contre le
  schéma, avec `jsonschema` (déjà dans `requirements.txt`).

Échantillons réels agrégés pour démarrer sans le lakehouse (M3) : [`samples/`](samples/README.md).
