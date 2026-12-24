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
| `gold.predictions`   | table Delta (Gold)   | M3                        | M3 (tournées), M4 | à écrire |
| `gold.routes`        | table Delta (Gold)   | M3                        | M4                | à écrire |
| `station_state`      | collection MongoDB   | M4                        | M4 (dashboard)    | [Publié (PR #26)](station_state/README.md) |
| `alerts`             | collection MongoDB   | M4                        | M4 (dashboard)    | [Publié (PR #26)](alerts/README.md) |
| `rejected_events`    | collection MongoDB   | M4                        | M4 (diagnostic)   | [Publié (PR #26)](rejected_events/README.md) |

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
