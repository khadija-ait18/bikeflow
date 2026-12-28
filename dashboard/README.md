# `dashboard/`

**Propriétaire :** M4

**Rôle :** Tableau de bord Streamlit (état des stations, alertes, prévisions, tournées).

## 1. Contribution M4 — Jalon J2

L'objectif du jalon J2 côté M4 est de préparer la consommation
des données historiques par le futur tableau de bord BikeFlow,
en respectant les contrats de données définis avec M2.

Cette contribution comprend :

- Le chargement des données Gold au format Parquet.
- La validation des colonnes et des valeurs essentielles.
- La vérification des horodatages UTC et de leur granularité horaire.
- La validation de la colonne de partitionnement `hour_date`.
- La correspondance entre les identifiants historiques et GBFS.
- L'agrégation des données historiques par station et par heure.
- La détection des contradictions météorologiques avant agrégation.
- L'optimisation de l'agrégation avec les opérations natives de Pandas.
- Les tests unitaires et d'intégration sur les données disponibles.

## 2. Organisation des fichiers

```text
dashboard/
├── __init__.py
├── README.md
├── data_loader.py
└── station_mapping.py

tests/
├── test_dashboard_data.py
└── test_dashboard_mapping.py
```

### `data_loader.py`

Module responsable du chargement et de la validation
des données historiques.

| Fonction                       | Responsabilité                                |
| ------------------------------ | --------------------------------------------- |
| `load_gold_hourly()`           | Charger un fichier Parquet Gold               |
| `validate_gold_columns()`      | Vérifier les colonnes obligatoires du contrat |
| `validate_gold_values()`       | Contrôler les valeurs essentielles            |
| `validate_gold_keys()`         | Vérifier l'unicité de la clé Gold             |
| `load_validated_gold_hourly()` | Charger et valider les données                |

Les colonnes obligatoires sont récupérées directement depuis
`contracts/gold.hourly/schema.json`, afin de respecter
le contrat commun sans dupliquer sa définition.

Les contrôles portent notamment sur :

- Les valeurs nulles des champs essentiels.
- Les identifiants de station textuels et non vides.
- Les horodatages `hour_start` en UTC et alignés sur une heure entière.
- Le type et la cohérence UTC de `hour_date`.
- Les nombres de départs et d'arrivées entiers et non négatifs.
- L'unicité de la clé `(station_id, hour_start)`.

Ces contrôles ciblent les besoins du dashboard et ne remplacent
pas une validation exhaustive du contrat Gold.

Les horodatages non alignés sur une heure entière sont rejetés,
sans correction automatique, afin de préserver la granularité
et l'intégrité des clés d'agrégation.

Le rejet des colonnes supplémentaires et la validation
des valeurs négatives des lags restent à compléter.

### `station_mapping.py`

Module responsable de la correspondance entre les stations
historiques et les stations GBFS.

| Fonction                     | Responsabilité                                                               |
| ---------------------------- | ---------------------------------------------------------------------------- |
| `load_station_mapping()`     | Charger la table officielle M2                                               |
| `validate_station_mapping()` | Vérifier les propriétés nécessaires à la jointure                            |
| `map_gold_stations()`        | Associer les identifiants historiques aux identifiants GBFS                  |
| `aggregate_gold_stations()`  | Contrôler la cohérence météo et agréger les données par station et par heure |

Le module réutilise la fonction `read_station_mapping()`
fournie par M2 dans `lakehouse/stations.py`.

La table de correspondance n'est ni régénérée ni modifiée
par M4.

## 3. Contrats et dépendances

| Ressource                                      | Propriétaire | Utilisation M4                         |
| ---------------------------------------------- | ------------ | -------------------------------------- |
| `contracts/gold.hourly/`                       | M2           | Schéma des données historiques         |
| `contracts/samples/gold_hourly_sample.parquet` | M2           | Échantillon de validation              |
| `reference/station_mapping.csv`                | M2           | Correspondance des stations            |
| `lakehouse/stations.py`                        | M2           | Lecture de la table de correspondance  |
| `contracts/gold.hourly.export/`                | M2           | Futur export Parquet pour le dashboard |

Les dépendances Python utilisées sont celles définies
dans le fichier `requirements.txt` commun.

Aucune dépendance supplémentaire n'est introduite au J2.

## 4. Règles de correspondance des stations

Les données Gold utilisent les identifiants historiques
des trajets, tandis que les données temps réel utilisent
les identifiants GBFS.

La correspondance est réalisée par jointure gauche :

```text
gold.station_id = mapping.trip_station_id
```

La cardinalité `many_to_one` garantit qu'une ligne historique
ne peut pas être multipliée par la jointure.

Les règles suivantes sont respectées :

- Les identifiants sont conservés sous forme textuelle.
- Les suffixes `_` ne sont jamais supprimés automatiquement.
- Les stations sans correspondance restent disponibles.
- Plusieurs identifiants historiques peuvent correspondre
  à une même station GBFS.
- L'agrégation est réalisée avant toute future jointure
  avec MongoDB.

Deux colonnes internes au dashboard sont introduites :

- `station_key` : identifiant GBFS si disponible,
  sinon identifiant historique.
- `has_gbfs_mapping` : indique si une correspondance GBFS existe.

Ces colonnes ne modifient pas le contrat Gold partagé.

La présence de `has_gbfs_mapping` dans la clé d'agrégation
permet de distinguer les identifiants historiques non associés
des identifiants GBFS, même en cas de collision textuelle.

## 5. Règles d'agrégation

Le regroupement est réalisé selon la clé :

```text
(station_key, has_gbfs_mapping, hour_start)
```

| Donnée                        | Traitement                                            |
| ----------------------------- | ----------------------------------------------------- |
| `departures`                  | Somme                                                 |
| `arrivals`                    | Somme                                                 |
| Lags de départs et d'arrivées | Somme des valeurs disponibles                         |
| Lags entièrement nuls         | Conservation de NULL                                  |
| `temperature`                 | Première valeur non nulle après contrôle de cohérence |
| `precipitation`               | Première valeur non nulle après contrôle de cohérence |
| `hour_local`                  | Conservation de la première valeur                    |
| `hour_date`                   | Conservation de la première valeur                    |

### 5.1. Optimisation de l'agrégation

Les départs, les arrivées et leurs lags sont agrégés avec
la méthode native Pandas `groupby().sum(min_count=1)`.

Le paramètre `min_count=1` permet de conserver NULL lorsque
toutes les valeurs d'un groupe sont manquantes.

Cette implémentation remplace les fonctions lambda exécutées
pour chaque groupe et chaque colonne.

Un même objet de regroupement est réutilisé pour :

- Le contrôle de cohérence météorologique.
- La somme des départs, des arrivées et de leurs lags.
- La sélection des premières valeurs non nulles.

Les résultats sont réunis selon leur index de regroupement
avec `pd.concat()`, puis l'index est réinitialisé avec
`reset_index()`.

Cette optimisation conserve les règles métier et la structure
de sortie de l'agrégation.

### 5.2. Contrôle de cohérence météorologique

Les données météorologiques ne sont jamais additionnées.

Avant l'agrégation, les valeurs distinctes non nulles de
`temperature` et `precipitation` sont comptées pour chaque
groupe `(station_key, has_gbfs_mapping, hour_start)` avec
la méthode `nunique(dropna=True)`.

| Situation                    | Comportement                         |
| ---------------------------- | ------------------------------------ |
| Valeurs identiques           | Conservation de la valeur            |
| Valeurs partiellement nulles | Conservation de la valeur disponible |
| Valeurs entièrement nulles   | Conservation de NULL                 |
| Valeurs contradictoires      | Rejet avec `ValueError`              |

Ce contrôle empêche la sélection silencieuse d'une valeur
météorologique contradictoire lors de l'agrégation.

Par exemple, si deux identifiants historiques associés à une
même station GBFS présentent des températures différentes
pour une même heure, l'agrégation est interrompue.

Des tests synthétiques couvrent les contradictions de
température et de précipitations entre deux identifiants
historiques associés à une même station GBFS.

Les conventions d'agrégation ont été confirmées avec M2.
Leur formalisation dans le contrat `gold.hourly`
est prévue lors du jalon J3 par M2.

M2 prévoit une météo commune à New York pour chaque heure.
La cohérence globale entre les stations sera à vérifier
avec les véritables données Open-Meteo au J3.

L'échantillon Gold du J2 contient uniquement des valeurs
météorologiques nulles. Les tests synthétiques permettent
donc de vérifier les contradictions indépendamment
de la disponibilité des données Open-Meteo.

## 6. Exemple d'utilisation

Depuis la racine du projet :

```python
from dashboard.data_loader import load_validated_gold_hourly

from dashboard.station_mapping import (
    load_station_mapping,
    map_gold_stations,
    aggregate_gold_stations,
)

gold = load_validated_gold_hourly(
    "contracts/samples/gold_hourly_sample.parquet"
)

mapping = load_station_mapping()

mapped = map_gold_stations(gold, mapping)

aggregated = aggregate_gold_stations(gold, mapping)

print(aggregated.head())
```

## 7. Résultats de validation

### Table de correspondance M2

Version utilisée au jalon J2 : novembre 2026.

| Indicateur                            | Résultat |
| ------------------------------------- | -------: |
| Identifiants historiques              |    2 448 |
| Identifiants avec correspondance GBFS |    2 436 |
| Identifiants sans correspondance      |       12 |
| Identifiants historiques dupliqués    |        0 |
| Stations GBFS distinctes              |    2 433 |

### Échantillon Gold

| Indicateur         | Avant jointure | Après jointure | Après agrégation |
| ------------------ | -------------: | -------------: | ---------------: |
| Nombre de lignes   |          1 680 |          1 680 |            1 680 |
| Nombre de stations |              5 |              5 |                5 |
| Départs            |         16 402 |         16 402 |           16 402 |
| Arrivées           |         16 473 |         16 473 |           16 473 |

Aucune perte ni multiplication des lignes n'a été observée
lors de la jointure.

Les volumes de départs et d'arrivées sont conservés.

Les correspondances multiples et les stations non associées
sont également testées avec des données fictives.

## 8. Exécution des tests

### Environnement local

```bash
python -m pytest tests/test_dashboard_data.py tests/test_dashboard_mapping.py -v
```

### Environnement Docker commun

```bash
docker compose --profile spark run --rm --no-deps spark pytest -v -p no:cacheprovider tests/test_dashboard_data.py tests/test_dashboard_mapping.py
```

### Suite globale du projet

```bash
docker compose --profile spark run --rm --no-deps spark pytest -v -p no:cacheprovider tests
```

### 8.1. Résultats après les corrections de la review J2

| Suite                                       | Résultat |    Durée |
| ------------------------------------------- | -------: | -------: |
| Chargement et validation Gold               |    20/20 |        — |
| Mapping, agrégation et météo                |    24/24 |        — |
| Total des tests dashboard M4 en local       |    44/44 |   1,68 s |
| Total des tests dashboard M4 dans Docker    |    44/44 |   3,45 s |
| Suite globale dans Docker après corrections |  196/196 | 126,86 s |

Les tests Docker ont été exécutés dans l'environnement
Linux commun avec Python 3.12.16 et pytest 8.3.5.

Avant les corrections de la review, la suite globale
comptait 191 tests réussis dans Docker.

Après les corrections, les 196 tests globaux ont réussi,
sans échec ni erreur.

Deux avertissements de dépréciation provenant de PySpark
ont été observés pendant le test M2
`tests/test_station_mapping.py::test_mapping_from_trips`.

Ces avertissements étaient déjà présents avant les corrections
et ne sont pas bloquants.

Aucune régression n'a été détectée par la suite globale.

### 8.2. Renforcement des tests après review

Le test initial de cohérence météorologique sur l'échantillon
Gold a été remplacé par des tests synthétiques permettant
de détecter réellement les contradictions.

Les nouveaux contrôles couvrent :

- Les contradictions de température.
- Les contradictions de précipitations.
- La conservation des valeurs météo entièrement nulles.
- Les horodatages contenant des minutes non nulles.
- Les horodatages contenant des secondes non nulles.
- Les horodatages contenant des fractions de seconde.

Les tests existants vérifiant les valeurs météo identiques,
les valeurs partiellement nulles, les lags et la conservation
des volumes ont été maintenus.

Le nombre total de cas de test M4 est passé de 39 à 44.

### 8.3. Observation des performances

L'optimisation de l'agrégation a été validée avec la même
suite de 41 tests M4, avant l'ajout des trois cas de test
relatifs à la granularité horaire.

| Implémentation           | Tests réussis | Durée observée |
| ------------------------ | ------------: | -------------: |
| Agrégation avec lambda   |         41/41 |         5,00 s |
| Agrégation native Pandas |         41/41 |         1,68 s |

Une réduction d'environ 66,4 % du temps total d'exécution
de cette suite de tests a été observée.

Ces résultats correspondent à deux exécutions de la suite
de tests locale et ne constituent pas un benchmark
de l'agrégation sur un mois complet de données.

## 9. Limites et prochains jalons

La contribution J2 prépare la consommation des données
historiques, sans implémenter le tableau de bord final.

Les limites actuelles sont :

- Validation sur un échantillon Gold et des données fictives,
  et non sur l'intégralité du lakehouse.
- Lecture d'un fichier Parquet individuel uniquement.
- Certains tests dépendent de la version actuelle
  de l'échantillon et de la table de correspondance.
- Validation non exhaustive du schéma Gold, notamment
  pour les colonnes supplémentaires et les lags négatifs.
- Cohérence des véritables données Open-Meteo à vérifier
  lorsque celles-ci seront disponibles.
- Contrôle météo limité aux groupes d'agrégation,
  sans validation globale entre toutes les stations.
- Performances de l'agrégation optimisée non encore mesurées
  sur un mois complet de données historiques.
- Les tests actuels ne valident pas un pipeline temps réel
  complet ni les performances à grande échelle.

Les prochaines intégrations sont prévues progressivement :

- J3 : intégration avec le producteur Kafka de M1.
- J4 : Spark Structured Streaming et alertes dans MongoDB.
- J5 : consommation de l'export Gold produit par le DAG M2.
- J6 : finalisation et validation de bout en bout du dashboard.

M4 ne lit pas directement les fichiers Parquet internes
des tables Delta.

La consommation de l'export partitionné respectera
le contrat `gold.hourly.export`.

Au J5, la lecture de l'export reposera notamment sur :

- La lecture du fichier `manifest.json`.
- L'identification du répertoire `data_dir`.
- La déclaration explicite du partitionnement `hour_date`
  avec le type Arrow `date32`.
- L'utilisation de `dtype_backend="numpy_nullable"`.
- Le respect des mécanismes de publication et de
  rafraîchissement définis dans le contrat d'export.

Les données temps réel seront filtrées sur une seule source
(`live` ou `replay`) avant toute jointure avec MongoDB.

## 10. Utilisation de l'intelligence artificielle

ChatGPT a été utilisé comme outil d'accompagnement pour
comprendre les contrats, structurer les étapes de développement,
proposer des implémentations, expliquer les choix techniques
et préparer les tests.

L'outil a également accompagné l'analyse des remarques
de la review, l'amélioration des contrôles météorologiques,
l'optimisation de l'agrégation et la mise à jour
de la documentation technique.

Les modifications ont été intégrées et testées localement
par M4, puis vérifiées dans l'environnement Docker commun.
