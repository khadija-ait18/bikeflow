# BikeFlow — Architecture cible

**J1 · M2 · [Issue #21](https://github.com/khadija-ait18/bikeflow/issues/21) · Version proposée à la revue**

Ce document décrit l'architecture **visée**, pas l'état du code. Au 22/12/2026, l'environnement
Docker et les scripts d'exploration des sources existent ; le producteur Kafka, le rejeu, les jobs
Bronze/Silver/Gold, les DAG métier et le dashboard restent à écrire.

Certaines informations viennent de travaux non encore fusionnés dans `main`. Elles sont signalées
par leur PR :
[#15](https://github.com/khadija-ait18/bikeflow/pull/15) (prototype streaming, M4),
[#17](https://github.com/khadija-ait18/bikeflow/pull/17) (protocole de prévision, M3),
[#26](https://github.com/khadija-ait18/bikeflow/pull/26) (contrats MongoDB, M4).
Le profilage, la correspondance des stations et les contrats Silver/Gold (M2) sont dans `main`
depuis la fusion de la [PR #20](https://github.com/khadija-ait18/bikeflow/pull/20), et le calcul de
`event_id` (M1) depuis celle de la [PR #13](https://github.com/khadija-ait18/bikeflow/pull/13).

## 1. Vue d'ensemble

**(a) Vue d'ensemble**

```mermaid
flowchart TB
  SRC["Sources externes<br/>GBFS, CSV, météo"]

  subgraph RT["Chaîne temps réel"]
    PROD["Producteur / rejeu<br/><b>M1</b>"]
    KAFKA[["Kafka<br/><b>M1</b>"]]
    STREAM["Spark Streaming<br/><b>M4</b>"]
    MONGO[("MongoDB<br/><b>M4</b>")]
  end

  AIRFLOW{{"Airflow<br/><b>M2</b>"}}
  MAP[/"Correspondance<br/>des stations<br/><b>M2</b>"/]

  subgraph BATCH["Chaîne batch"]
    BRONZE[("Delta Bronze<br/><b>M2</b>")]
    SILVER[("Delta Silver<br/><b>M2</b>")]
    GOLD[("Delta Gold<br/><b>M2, M3</b>")]
    ML["ML et tournées<br/><b>M3</b>"]
  end

  DASH["Dashboard<br/><b>M4</b>"]

  SRC -->|"JSON GBFS,<br/>CSV (rejeu)"| PROD
  PROD -->|"station.status.v1"| KAFKA
  KAFKA -->|"station.status.v1"| STREAM
  STREAM -->|"station_state<br/>alerts<br/>rejected_events"| MONGO
  MONGO -->|"station_state<br/>alerts"| DASH

  SRC -->|"CSV, JSON"| BRONZE
  BRONZE -->|"données brutes"| SILVER
  SILVER -->|"silver.trips"| GOLD
  GOLD -->|"gold.hourly"| ML
  ML -->|"gold.predictions<br/>gold.routes"| GOLD
  GOLD -->|"tables Gold"| DASH

  MAP -.->|"station_mapping"| PROD
  MAP -.->|"station_mapping"| GOLD
  MAP -.->|"station_mapping"| DASH

  AIRFLOW ==>|"orchestre"| BATCH

  classDef m1 fill:#dbeafe,stroke:#1d4ed8,color:#0f172a
  classDef m2 fill:#dcfce7,stroke:#15803d,color:#0f172a
  classDef m3 fill:#fef3c7,stroke:#b45309,color:#0f172a
  classDef m4 fill:#fce7f3,stroke:#be185d,color:#0f172a
  classDef ext fill:#f1f5f9,stroke:#64748b,color:#0f172a
  class PROD,KAFKA m1
  class BRONZE,SILVER,GOLD,MAP,AIRFLOW m2
  class ML m3
  class STREAM,MONGO,DASH m4
  class SRC ext
```

**(b) Détail de la chaîne batch**

```mermaid
flowchart TB
  AIRFLOW{{"Airflow<br/>DAG batch<br/><b>M2</b>"}}

  METEO["Open-Meteo<br/>historique<br/><b>externe</b>"]
  CSV["CSV Citi Bike<br/>mensuels<br/><b>externe</b>"]
  GBFS["API GBFS<br/>Citi Bike<br/><b>externe</b>"]
  MAP[/"Correspondance<br/>des stations<br/><b>M2</b>"/]

  subgraph BATCH["Chaîne batch"]
    BRONZE[("Delta Bronze<br/><b>M2</b>")]
    SILVER[("Delta Silver<br/>trips<br/><b>M2</b>")]
    HOURLY[("Delta Gold<br/>hourly<br/><b>M2</b>")]
    ML["ML<br/>prévision H+1<br/><b>M3</b>"]
    PRED[("Delta Gold<br/>predictions<br/><b>M3</b>")]
    TOUR["Tournées<br/>heuristique<br/><b>M3</b>"]
    ROUTES[("Delta Gold<br/>routes<br/><b>M3</b>")]
  end

  DASH["Dashboard<br/>Streamlit<br/><b>M4</b>"]

  AIRFLOW ==>|"orchestre"| BATCH

  METEO -->|"JSON Open-Meteo"| BRONZE
  CSV -->|"CSV, 13 colonnes"| BRONZE
  BRONZE -->|"trajets bruts"| SILVER
  SILVER -->|"silver.trips"| HOURLY
  BRONZE -->|"météo horaire<br/>UTC"| HOURLY
  HOURLY -->|"gold.hourly"| ML
  ML -->|"gold.predictions"| PRED
  PRED -->|"gold.predictions"| TOUR
  TOUR -->|"gold.routes"| ROUTES

  HOURLY -->|"gold.hourly"| DASH
  PRED -->|"gold.predictions"| DASH
  ROUTES -->|"gold.routes"| DASH

  CSV -.->|"short_name"| MAP
  GBFS -.->|"station_information"| MAP
  MAP -.->|"station_mapping"| HOURLY
  MAP -.->|"station_mapping"| TOUR

  classDef m2 fill:#dcfce7,stroke:#15803d,color:#0f172a
  classDef m3 fill:#fef3c7,stroke:#b45309,color:#0f172a
  classDef m4 fill:#fce7f3,stroke:#be185d,color:#0f172a
  classDef ext fill:#f1f5f9,stroke:#64748b,color:#0f172a
  class BRONZE,SILVER,HOURLY,MAP,AIRFLOW m2
  class ML,PRED,TOUR,ROUTES m3
  class DASH m4
  class GBFS,CSV,METEO ext
```

**(c) Détail de la chaîne temps réel**

```mermaid
flowchart TB
  CSV["CSV Citi Bike<br/>mensuels<br/><b>externe</b>"]
  MAP[/"Correspondance<br/>des stations<br/><b>M2</b>"/]

  subgraph RT["Chaîne temps réel"]
    GBFS["API GBFS<br/>Citi Bike<br/><b>externe</b>"]
    REJEU["Simulateur<br/>de rejeu<br/><b>M1</b>"]
    PROD["Producteur<br/>Python<br/><b>M1</b>"]
    KAFKA[["Kafka<br/>clé station_id<br/><b>M1</b>"]]
    STREAM["Spark Structured<br/>Streaming<br/><b>M4</b>"]
    MONGO[("MongoDB<br/><b>M4</b>")]
  end

  DASH["Dashboard<br/>Streamlit<br/><b>M4</b>"]

  CSV -->|"CSV, 13 colonnes"| REJEU
  GBFS -->|"JSON GBFS<br/>source=live"| PROD
  REJEU -->|"états<br/>source=replay"| PROD
  PROD -->|"station.status.v1"| KAFKA
  KAFKA -->|"station.status.v1"| STREAM
  STREAM -->|"station_state<br/>alerts<br/>rejected_events"| MONGO
  MONGO -->|"station_state<br/>alerts"| DASH

  MAP -.->|"station_mapping"| REJEU
  MAP -.->|"station_mapping"| DASH

  classDef m1 fill:#dbeafe,stroke:#1d4ed8,color:#0f172a
  classDef m2 fill:#dcfce7,stroke:#15803d,color:#0f172a
  classDef m4 fill:#fce7f3,stroke:#be185d,color:#0f172a
  classDef ext fill:#f1f5f9,stroke:#64748b,color:#0f172a
  class REJEU,PROD,KAFKA m1
  class MAP m2
  class STREAM,MONGO,DASH m4
  class GBFS,CSV ext
```

**Lecture.** Traits pleins : données, avec le contrat qui circule. Pointillés : table de
correspondance des stations. Trait épais : ordres d'exécution d'Airflow. Couleurs : bleu M1, vert M2,
jaune M3, rose M4, gris source externe. Aucune flèche ne relie
Airflow à la chaîne temps réel : le job de streaming est un processus continu, démarré séparément
et repris depuis son checkpoint. **Airflow ne le relance pas.** `rejected_events` s'arrête à MongoDB :
cette collection sert au diagnostic qualité de M4, pas à l'affichage des stations.

**État des contrats** (voir [`contracts/`](../contracts/README.md)) :

| Contrat | Producteur | Statut |
|---|---|---|
| [`station.status.v1`](../contracts/station.status.v1.md) | M1 | publié, avec le calcul de `event_id` (PR #13 fusionnée) |
| [`silver.trips`](../contracts/silver.trips/README.md), [`gold.hourly`](../contracts/gold.hourly/README.md) | M2 | publiés (PR #20 fusionnée) |
| `gold.predictions`, `gold.routes` | M3 | à écrire |
| `station_state`, `alerts`, `rejected_events` | M4 | définis et testés ([PR #26](https://github.com/khadija-ait18/bikeflow/pull/26)) |
| Correspondance des stations | M2 | documentée dans [`station_mapping.md`](station_mapping.md) (PR #20), sans contrat dans `contracts/` |

Les tests de la PR #26 portent sur les schémas et leurs exemples ; les écritures MongoDB restent à
implémenter. La PR soumet encore `rejected_events` et les durées de conservation à la validation de
l'équipe.

## 2. Composants

Les images et leurs versions viennent de `docker-compose.yml`. Celles marquées ¹ viennent de
`requirements.txt` : ces bibliothèques sont installées dans l'image Spark commune.

| Composant | Rôle | Technologie et version | Propriétaire | Entrée | Sortie |
|---|---|---|---|---|---|
| Producteur | Interroger GBFS, valider, publier | Python, kafka-python 3.0.12 ¹ | M1 | JSON GBFS | `station.status.v1` |
| Simulateur de rejeu | Reconstruire des états à partir des trajets, à débit réglable | Python, kafka-python 3.0.12 ¹ | M1 | CSV Citi Bike, correspondance des stations | `station.status.v1` (`source=replay`) |
| Bus de messages | Découpler le producteur du streaming | `apache/kafka:3.9.2`, KRaft, 1 broker | M1 | `station.status.v1` | `station.status.v1` |
| Streaming | Valider, isoler les messages invalides, dédupliquer, garder le dernier état, détecter les alertes | Spark Structured Streaming, `bikeflow/spark:3.5.3-delta3.2.1` | M4 | `station.status.v1` | `station_state`, `alerts`, `rejected_events` |
| Base d'état | Servir l'état courant et les alertes ; conserver dans `rejected_events` les messages Kafka rejetés pour erreur de données (diagnostic qualité) | `mongo:8.0.40` | M4 | `station_state`, `alerts`, `rejected_events` | `station_state`, `alerts`, `rejected_events` |
| Bronze | Conserver les données brutes, un lot remplaçable par mois de fichier | PySpark 3.5.3 + Delta 3.2.1 (image Spark) | M2 | CSV Citi Bike, JSON Open-Meteo | tables brutes internes à M2 |
| Silver | Typer, convertir en UTC, contrôler, dédupliquer | idem | M2 | Bronze | `silver.trips` |
| Gold `hourly` | Agréger par station et par heure, joindre la météo | idem | M2 | `silver.trips`, météo | `gold.hourly` |
| Correspondance des stations | Relier les identifiants des deux chaînes | PySpark, fichiers Parquet et CSV | M2 | identifiants des trajets, `station_information` | `station_mapping_AAAAMM` |
| Prévision H+1 | Prévoir départs et retours par station | scikit-learn 1.5.2 ¹ (Gradient Boosting) | M3 | `gold.hourly` | `gold.predictions` |
| Tournées | Proposer des transferts de vélos | Python, heuristique gloutonne | M3 | `gold.predictions`, stocks, capacités | `gold.routes` |
| Orchestration | Planifier le batch | `apache/airflow:3.3.2-python3.12`, LocalExecutor | M2 | — | — |
| Métadonnées Airflow | Stocker l'état des DAG, aucune donnée métier | `postgres:16-alpine` | M2 | — | — |
| Dashboard | Afficher état, alertes, prévisions, tournées | Streamlit 1.45.1 ¹, port 8501 réservé, service absent de Compose | M4 | `station_state`, `alerts`, tables Gold | — |

Les tables `gold.predictions` et `gold.routes` sont stockées dans le lakehouse de M2, mais
**produites par M3**, conformément à `contracts/README.md`.

Un document de `rejected_events` représente **un message Kafka rejeté pour erreur de données**, avec
ses motifs et ses coordonnées Kafka, et non un incident de disponibilité. Les doublons et les
observations tardives valides n'y figurent pas : ils sont comptabilisés séparément. Une panne de
MongoDB ou de Spark doit déclencher une reprise, pas un rejet.

### DAG batch

1. **Collecte** : archive mensuelle des trajets, météo historique, fiche `station_information`.
2. **Qualité** : chargement Bronze puis Silver, mise en quarantaine des lignes non conformes. Le
   contrat proposé prévoit l'échec du chargement si plus de 1 % des lignes d'un mois sont rejetées
   (seuil à confirmer au J2).
3. **Agrégation** : `gold.hourly`, puis les traitements de M3 (`gold.predictions`, `gold.routes`).
4. **Export** : mise à disposition des tables Gold pour le dashboard (export Parquet proposé, à confirmer, section 5).

## 3. Justification des choix

### Lambda simplifiée plutôt que Kappa

Une architecture Kappa ferait tout passer par un seul flux. Elle convient mal ici :

- **Les deux sources n'ont ni la même nature ni le même rythme.** GBFS donne des *états* de
  stations (TTL annoncé de 60 s). Les trajets sont des *mouvements*, publiés par archive mensuelle.
  L'un ne se déduit pas exactement de l'autre.
- **Le batch a besoin de tout l'historique** : grille horaire complète, décalages jusqu'à 168 h,
  découpage chronologique pour l'évaluation. Novembre 2026 compte 3 729 718 trajets ; les faire
  transiter par un unique broker limité à 1 Go n'apporterait rien, le fichier étant déjà complet.
- **Le défaut classique de Lambda est limité** : les deux chaînes ne calculent pas la même mesure
  (état et alertes d'un côté, comptes horaires et prévisions de l'autre), donc la logique métier
  n'est pas écrite deux fois.

L'architecture est dite *simplifiée* parce qu'aucune couche ne fusionne une vue batch et une vue
temps réel de la même mesure. Les deux chaînes se rejoignent dans le dashboard, grâce à la table de
correspondance. Le rejeu reprend une idée de Kappa : l'historique repasse par le même topic et le
même job, ce qui permet de tester le streaming sans dépendre de l'API.

### Clé Kafka et partitions

- **Clé `station_id`** : tous les messages d'une station vont dans la même partition, et Kafka
  garantit l'ordre au sein d'une partition. C'est l'ordre d'arrivée, pas celui des observations :
  M4 compare donc aussi `event_time`.
- C'est l'identifiant **GBFS**, jamais le `short_name` des trajets. Le rejeu traduit ses
  identifiants avec la table de correspondance avant de publier.
- **3 partitions**, valeur par défaut du broker (`KAFKA_NUM_PARTITIONS`). Avec 2 497 stations
  publiables et une interrogation par minute, le débit direct ne dépasse pas environ 42 messages
  par seconde en moyenne (2 497 / 60) : le parallélisme n'est pas la contrainte.
- Changer le nombre de partitions modifie l'affectation des clés. Il faut le fixer avant la
  première collecte durable. Le facteur de réplication est 1 : un seul broker, donc pas de
  tolérance aux pannes.

### Watermark et fenêtres

- **Watermark initial : 10 minutes** sur `event_time`, valeur retenue par M4 (PR #19), à confirmer
  par la mesure. Les publications GBFS observées
  sont espacées de 60 s (cinq cas) ou 120 s (trois cas), mais cela ne mesure pas le retard des
  événements dans Spark. M1 et M4 doivent le mesurer avant de figer la valeur.
- Il sert à **borner la mémoire de la déduplication** par `event_id` : sans lui, Spark garderait
  tous les identifiants vus.
- **Le dernier état et les alertes critiques ne demandent pas de fenêtre** : ils se calculent
  message par message. Des fenêtres ne seront utiles que pour des indicateurs agrégés dans le temps ;
  aucun n'est défini à ce jour.
- **Une requête de streaming par `source`**, chacune avec son checkpoint. Le watermark suit
  l'`event_time` le plus récent de la requête. Si direct et rejeu la partagent, un message direct
  de décembre 2026 rendrait « en retard » un rejeu daté de novembre, qui pourrait être écarté.

### Formats de stockage

- **JSON dans Kafka** : lisible, simple à tester (`station.status.v1.test.jsonl`) et suffisant à ce
  débit. JSON n'impose pas de schéma : le consommateur valide les 14 champs et isole les messages
  invalides dans `rejected_events`.
- **Delta dans le lakehouse** : transactions ACID, `MERGE`, schéma contrôlé à l'écriture et
  historique des versions.
- **Partitionnement.** Bronze par `_ingest_month` (`AAAAMM`, mois du fichier source et non date de
  chargement), Silver par `start_date` (date UTC de `start_time`), Gold `hourly` par `hour_date`
  (date UTC de `hour_start`). Une partition par jour contient environ 124 000 lignes en Silver et
  59 000 en Gold : la taille des fichiers est à mesurer au J2, avec compactage (`OPTIMIZE`) ou
  retour au mois si besoin. Les contrats de la PR #20, sans partitionnement au J1, restent à aligner.

### Idempotence

Relancer un traitement ne doit rien dupliquer. Chaque étape a son mécanisme :

| Étape | Mécanisme |
|---|---|
| Producteur → Kafka | `event_id` déterministe : un renvoi porte le même identifiant. Le contrat (PR #13, fusionnée) définit un SHA-256 des champs de l'observation, sans `ingest_time`. En rejeu, il inclut `ride_id` et le type de mouvement. |
| Kafka → Spark | Déduplication par `event_id` dans la limite du watermark, checkpoint pour la reprise. |
| Spark → MongoDB | Upsert : `station_state` par (`source`, `station_id`), seulement si `event_time` est plus récent ; `alerts` par `alert_id`, déterministe **par épisode d'alerte** et non par observation (voir ci-dessous) ; `rejected_events` par `rejection_id`, SHA-256 de `[topic, partition, offset]`, avec `$setOnInsert` pour conserver le premier rejet. |
| CSV → Bronze | `replaceWhere` sur la partition `_ingest_month` : relancer un mois remplace son lot, sans toucher aux autres. Même règle pour la quarantaine. |
| Bronze → Silver | `MERGE` Delta sur `trip_id`. Dédupliquer le lot **avant** le `MERGE`, qui échoue si plusieurs lignes sources visent la même ligne. |
| Silver → Gold `hourly` | `MERGE` sur (`station_id`, `hour_start`), avec `WHEN NOT MATCHED BY SOURCE … DELETE` borné à l'intervalle d'heures recalculé : les lignes obsolètes disparaissent, les autres mois restent intacts. Clés de `gold.predictions` et `gold.routes` à définir par M3. |

Cette stratégie est la même que dans `specification_m2.md` (PR #25, sections 3.1 et 3.2).

**Identité d'une alerte (PR #26).** Un document `alerts` représente un épisode, de son ouverture à sa
résolution. `alert_id` est le SHA-256 hexadécimal de la sérialisation JSON UTF-8 compacte du tableau
`[source, station_id, alert_family, opening_event_id]`, où `alert_family` vaut `BIKES`
(`LOW_BIKES`, `EMPTY`) ou `DOCKS` (`LOW_DOCKS`, `FULL`) et `opening_event_id` est l'événement qui a
ouvert l'épisode. Tant que l'épisode dure, même si la gravité change, `alert_id` est conservé et le
document est mis à jour ; après résolution, une nouvelle rupture ouvre un nouvel épisode. Un index
unique partiel garantit un seul épisode `ACTIVE` par (`source`, `station_id`, `alert_family`).

L'upsert MongoDB reste nécessaire malgré la déduplication : après une panne, Spark peut
réécrire un micro-lot déjà envoyé à MongoDB.

### Séparation live / replay

Les deux flux partagent le topic et le schéma ; le champ `source` les distingue. L'état est conservé
par couple (`source`, `station_id`) : un rejeu n'écrase donc jamais le dernier état réel. Le
dashboard doit afficher la source, et les alertes de rejeu ne doivent pas être présentées comme
réelles.

### Fuseaux horaires

- **UTC dans tous les échanges et tables** : suffixe `Z` en JSON, `timestamp` UTC dans Delta, `Date`
  BSON dans MongoDB. Spark et Airflow sont configurés en UTC.
- **Les CSV sont en heure de New York sans décalage.** Le profilage de novembre 2026 l'établit :
  pointes à 8 h et 17 h, et 1 137 durées négatives, toutes pendant l'heure répétée du 1ᵉʳ novembre.
  La conversion se fait une seule fois, en Silver. Le rejeu, qui lit les CSV, doit appliquer la même règle.
- **`America/New_York` pour les variables calendaires** (heure, jour de semaine) : la demande suit
  l'heure locale. `gold.hourly` fournit `hour_local` avec son décalage.

## 4. Limites et risques connus

### Stations sans correspondance

Les trajets utilisent le `short_name` GBFS, le temps réel le `station_id`. Aucun identifiant de
trajet n'est égal à un `station_id`.

| Mesure (instantanés GBFS du 21/12/2026) | Janvier 2025 (M1) | Novembre 2026 (M2) |
|---|---:|---:|
| Identifiants de station distincts | 2 277 | 2 448 |
| Appariés par `short_name` | 2 112 (92,75 %) | 2 433 (99,39 %) |

Sur ces deux mois, le plus ancien est le moins bien apparié : il faut conserver un instantané GBFS
daté par mois. En novembre, 12 identifiants restent sans correspondance après le repli par nom :
5 internes, exclus de Gold, et 7 stations publiques, qui gardent par défaut leur identifiant
historique (décision au J2 avec M3). Ces 7 stations ont des prévisions possibles, mais ni état
temps réel ni capacité. À l'inverse, 87 stations GBFS n'ont aucun trajet ce mois-là.

Côté temps réel, 24 fiches de capacité nulle sont isolées avant publication, car le contrat exige
une capacité positive.

### Stocks simulés en rejeu

Les stocks rejoués sont **reconstruits** à partir des trajets, d'un stock initial et d'une capacité
supposés. **Ce ne sont pas des observations.** Les déplacements de vélos par l'exploitant ne sont
pas décrits par les trajets, et les mouvements impossibles sont journalisés plutôt qu'appliqués. Ces
stocks servent aux tests et à la comparaison de scénarios, jamais à mesurer la disponibilité réelle.

### Demande latente non observée

Les trajets décrivent les courses réalisées, pas les tentatives échouées devant une station vide ou
pleine. Un zéro dans `gold.hourly` peut donc signifier « pas de demande » ou « pas de vélo ». Les
prévisions portent sur la demande **servie**, et les « demandes non servies » restent un indicateur
estimé.

### Prévision en direct

Les trajets sont publiés par mois : l'archive de novembre 2026 a été mise en ligne le 7 décembre.
Les décalages de 1 h, 24 h et 168 h de `gold.hourly` **ne sont donc pas disponibles pour l'heure
courante**. La prévision s'évalue sur l'historique ou en rejeu ; une prévision réellement en direct
demanderait d'autres variables. De même, la météo jointe dans Gold est observée : pour H+1, il faut
une prévision disponible à l'heure de décision.

### Mémoire du Codespace

- Le profil `all` réserve jusqu'à 9,5 Go sur 16 Go ; environ 1,8 Go sont utilisés au repos.
- **Le conteneur Spark est partagé** : 4 Go pour les jobs de M2, l'entraînement de M3 et le streaming
  de M4. Le driver est réglé à 2 Go **par session** ; un streaming et un batch simultanés peuvent
  donc saturer le conteneur (`OOMKilled`, code 137).
- Mesures : ne lancer que les profils utiles, traiter un mois à la fois, éviter `.toPandas()` et
  `.collect()` sur une grosse table, ne pas lancer un gros batch pendant une démonstration temps réel.

## 5. Décisions retenues et points à trancher

**Décisions retenues**

| Décision | Contenu | Qui |
|---|---|---|
| **Définition de H+1** | À l'heure de décision `t`, la cible est `[t, t + 1 h[` : à 10 h, de 10 h inclus à 11 h exclu. Le décalage à 1 h de `gold.hourly` porte donc sur une heure terminée à la décision. `problem_statement.md` est aligné dans la PR #17. | M3, M2 |
| **Mois de référence** | Novembre 2026 pour le J2, mieux apparié à GBFS. Rejeu et Gold portent sur ce même mois ; janvier 2025 reste la période de comparaison. | M1, M2, M3 |

**Points à trancher**

| Point | Constat | Statut | Qui |
|---|---|---|---|
| **Lancement des jobs Spark par Airflow** | L'image Airflow ne contient pas PySpark, et `docker-compose.yml` ne lui donne aucun accès au conteneur Spark. Le mécanisme reste à choisir. | à trancher | M2 |
| **Stock courant pour les tournées** | Le calcul du stock projeté exige le stock courant, mais M3 n'est pas consommateur déclaré de `station_state`. **Proposition de M4** : accès de M3 en lecture seule à `station_state` pour l'heuristique de tournées. La lecture imposerait de passer par la table de correspondance. | proposé, à confirmer en équipe | M3, M4 |
| **Lecture de Gold par le dashboard** | Lire Delta via Spark ajoute une session de 2 Go. **Proposition de M4** : export Parquet des tables Gold pour le dashboard, produit par l'étape export du DAG Airflow (M2). | proposé, à confirmer en équipe | M2, M4 |
| **Kafka vers Bronze** | `contracts/README.md` déclare Bronze consommateur de `station.status.v1`. Ce flux n'est pas dans le schéma : à confirmer ou à retirer. | à trancher | M2 |
| **Retard toléré et seuil préventif** | Le watermark de 10 min et le seuil de 20 % (PR #19) sont des valeurs initiales de M4, à valider expérimentalement. | à trancher | M4, M1 |

## 6. Comment lire ce dépôt

Commencer par le [`README`](../README.md) pour lancer l'environnement, puis
[`problem_statement.md`](problem_statement.md) pour la question métier et
[`contracts/`](../contracts/README.md) pour les formats échangés. Suivre ensuite les données :
[`ingestion/`](../ingestion/README.md) et [`replay/`](../replay/README.md) (M1) alimentent Kafka ;
[`streaming/`](../streaming/README.md) (M4) produit l'état et les alertes ;
[`lakehouse/`](../lakehouse/README.md) (M2) construit Bronze, Silver et Gold, orchestrés par
[`airflow/`](../airflow/README.md) ; [`ml/`](../ml/README.md) et
[`optimization/`](../optimization/README.md) (M3) produisent prévisions et tournées ;
[`dashboard/`](../dashboard/README.md) (M4) les affiche. En support :
[`docker/`](../docker/README.md) et [`scripts/`](../scripts/README.md) pour l'environnement,
[`tests/`](../tests/README.md) pour les tests, [`notebooks/`](../notebooks/README.md) pour
l'exploration, [`data/`](../data/README.md) pour les données locales non versionnées, et
[`docs/`](README.md) pour la documentation : [infrastructure](infra.md), [sources](sources.md),
[validation des sources](data_validation.md), [profilage des trajets](profilage_trips.md) et
[correspondance des stations](station_mapping.md) (ces deux derniers issus de la PR #20, fusionnée).
