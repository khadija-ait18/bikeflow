# BikeFlow — Spécification M2 : lakehouse, qualité des données et orchestration

**Jalon J1 — Issues #8 et #24 — Responsable : Khadija Ait Oumghar (M2)**  
Statut : proposition pour validation collective.

## 1. Objectif et périmètre

Transformer les archives mensuelles de trajets Citi Bike en tables fiables et rejouables : données brutes (Bronze), trajets nettoyés (Silver), agrégats horaires par station avec météo (Gold). M2 fournit ces tables à M3 (prévision H+1) et à M4 (tableau de bord), les orchestre avec Airflow et maintient l'environnement Docker commun. Le flux temps réel relève de M1 et M4 ; les tables `gold.predictions` et `gold.routes` sont hébergées dans le lakehouse mais produites par M3.

**État au 22/12/2026.** Existent : l'environnement Docker, les scripts de téléchargement, le profilage de novembre 2026, les contrats, les fonctions de transformation et un test Delta. Restent à écrire (à partir du J2) : les jobs Bronze, Silver et Gold, la jointure météo, les exports et les DAG métier. Le profilage, les contrats et le code M2 cités ici ont été fusionnés dans `main` par la [PR #20](https://github.com/khadija-ait18/bikeflow/pull/20) : les liens vers leurs fichiers sont actifs. Seule l'architecture, dans la [PR #22](https://github.com/khadija-ait18/bikeflow/pull/22), reste en attente de fusion.

Dans ce document, **mesuré** renvoie à un résultat obtenu, **proposé** à un choix à valider et **à mesurer** à une valeur encore inconnue.

## 2. Exigences fonctionnelles

| ID | Exigence | Justification |
|---|---|---|
| M2-EF01 | Télécharger l'archive mensuelle NYC et écrire un manifeste : URL, date, tailles, SHA-256, nombre de lignes. | Prouver l'origine et la complétude de chaque lot. |
| M2-EF02 | Charger en **Bronze** les 13 colonnes en texte, sans transformation métier, avec les métadonnées d'ingestion (mois source, fichier, date de chargement). | Pouvoir tout recalculer. Une lecture en nombre confondrait les stations `6131.1` et `6131.10`. |
| M2-EF03 | Conserver en Bronze la météo historique horaire d'Open-Meteo et un instantané GBFS `station_information` daté par mois. | Rendre la météo rejouable ; les stations changent avec le temps. |
| M2-EF04 | Construire **`silver.trips`** : typer, convertir en UTC, normaliser les identifiants de station, dédupliquer par `trip_id`, contrôler. | Donner une seule version propre des trajets. |
| M2-EF05 | Isoler les lignes non conformes en quarantaine avec leurs codes de rejet. | Ne perdre aucune ligne sans trace. |
| M2-EF06 | Produire la **table de correspondance** entre stations des trajets et fiches GBFS. | Relier les chaînes batch et temps réel, fournir noms, coordonnées et capacités. |
| M2-EF07 | Construire **`gold.hourly`** : départs et arrivées par station et par heure, sur une grille complète, avec 0 en l'absence de trajet. | Sans heures vides, un décalage d'une heure pourrait désigner une heure plus ancienne. |
| M2-EF08 | Calculer les décalages à 1 h, 24 h et 168 h des départs et des arrivées. | Variables d'entrée du modèle de M3. |
| M2-EF09 | Joindre température et précipitations à chaque heure (règle en 3.3). | Variables candidates de M3. |
| M2-EF10 | **Exporter** `gold.hourly` et la table de correspondance pour M3 et le tableau de bord. Format proposé : Parquet. | Éviter une session Spark de 2 Go par consommateur. |
| M2-EF11 | **Orchestrer** avec Airflow : collecte → qualité → agrégation → export. | Automatiser le rythme mensuel et tracer les exécutions. |
| M2-EF12 | Produire un rapport de qualité par mois : lignes lues, conformes, rejetées par code, doublons, valeurs manquantes, taux de correspondance. | Comparer les mois et détecter une dérive. |

### 2.1 DAG mensuel

| Étape | Tâches | Condition d'arrêt |
|---|---|---|
| Collecte | Archive des trajets, météo, instantané GBFS | Archive absente ou illisible, taille reçue incorrecte |
| Qualité | Bronze, Silver, quarantaine, rapport | Lignes Bronze ≠ manifeste, ou plus de 1 % de lignes rejetées (seuil proposé) |
| Agrégation | Correspondance des stations, `gold.hourly`, puis traitements de M3 | Clé dupliquée, grille incomplète, totaux incohérents avec Silver |
| Export | Fichiers pour M3 et le tableau de bord | Nombre de lignes exportées ≠ Gold |

Le mois est un paramètre du DAG, ce qui permet de reprendre un mois passé. L'archive de novembre 2026 a été mise en ligne le 7 décembre : la collecte doit donc tolérer un mois « pas encore publié ». Airflow n'orchestre pas le job de streaming de M4, qui est un processus continu.

## 3. Exigences techniques

| ID | Exigence |
|---|---|
| M2-ET01 | Tables Bronze, Silver et Gold au format **Delta Lake** (PySpark 3.5.3, Delta 3.2.1), schéma contrôlé à l'écriture. |
| M2-ET02 | Bronze partitionné par mois de fichier, Silver et Gold par date UTC (3.1). |
| M2-ET03 | Relancer un mois déjà chargé ne change ni le nombre de lignes ni les valeurs métier (3.2). |
| M2-ET04 | Horodatages stockés en **UTC** ; `America/New_York` pour lire les CSV et dériver les variables calendaires (3.3). |
| M2-ET05 | Reprise à l'étape échouée, sans état intermédiaire visible des consommateurs (3.4). |
| M2-ET06 | Exécution reproductible par Docker et `make`, versions figées dans `requirements.txt` (3.5). |
| M2-ET07 | Traitement d'un mois à la fois dans un driver Spark de 2 Go. |
| M2-ET08 | Aucun secret, archive, CSV brut ou table Delta dans Git. |

### 3.1 Partitionnement

| Table | Partitionnement | Raison |
|---|---|---|
| Bronze trajets et quarantaine | `_ingest_month` (`AAAAMM`) : mois du fichier source, pas date de chargement | Correspond à l'unité de chargement et de remplacement. |
| `silver.trips` | `start_date` : date UTC de `start_time` | Lire seulement les jours utiles. Environ 124 000 lignes par jour en novembre 2026. |
| `gold.hourly` | `hour_date` : date UTC de `hour_start` | Même grain que Silver. Environ 59 000 lignes par jour (2 443 stations × 24 h). |

**Limite.** Une partition par jour produit de petits fichiers. Mesurer leur taille au J2 et, si besoin, les compacter (`OPTIMIZE`) ou revenir au mois.

### 3.2 Idempotence

| Étape | Mécanisme proposé | Point d'attention |
|---|---|---|
| CSV → Bronze | `replaceWhere` sur la partition `_ingest_month` | Un simple ajout doublerait le lot en cas de relance. Delta refuse une ligne d'un autre mois. |
| Bronze → Silver | `MERGE` sur `trip_id` | Dédupliquer le lot avant : le `MERGE` échoue si plusieurs lignes sources visent la même ligne. `ingest_date` change à la relance. Un trajet retiré d'une archive republiée, ou rejeté après un changement de règle, reste en Silver : à traiter au J2. |
| Rejets → quarantaine | `replaceWhere` sur la partition `_ingest_month` | `trip_id` peut être absent : pas de `MERGE` possible. |
| Silver → `gold.hourly` | `MERGE` sur (`station_id`, `hour_start`), avec `WHEN NOT MATCHED BY SOURCE … DELETE` borné à l'intervalle d'heures recalculé | Un `MERGE` simple garderait les lignes devenues obsolètes, par exemple une station sortie du périmètre. Sans borne, la suppression effacerait les autres mois. |

**Stratégie commune.** `architecture.md` (PR #22) décrit les mêmes modes d'écriture, clés et partitions, à la suite de la revue de M1. Ces mécanismes ont été essayés sur de petites tables Delta ; le test sur un mois complet reste à faire (M2-T07).

**Un mois de fichier n'est pas un mois UTC.** Le fichier de novembre 2026 couvre, en heure de New York, les départs du `2026-11-01T04:00Z` au `2026-12-01T05:00Z` exclu, soit 721 heures. Trois règles en découlent :

- borner la suppression du `MERGE` Gold à l'intervalle d'heures exact, et non au mois UTC, sous peine d'effacer des heures issues d'un autre fichier ;
- calculer Gold à partir de tout Silver, et non du seul dernier fichier : 272 trajets de novembre arrivent en décembre ;
- lire les 168 heures précédentes pour les décalages et, après l'ajout tardif d'un mois ancien, recalculer aussi le mois suivant.

### 3.3 Fuseaux horaires et météo

- **Trajets.** Les CSV sont en heure de New York sans décalage. Mesuré sur novembre 2026 : pointes à 8 h et 17 h, et 1 137 durées négatives, toutes pendant l'heure répétée du 1ᵉʳ novembre. La conversion se fait une seule fois, en Silver. Cela répond à la question laissée ouverte par M1.
- **Passage à l'heure d'hiver.** Si l'arrivée ambiguë précède le départ, ajouter une heure. Après correction : 0 durée négative. Un trajet entièrement situé dans le second passage reste décalé d'une heure, sans moyen de le détecter.
- **Variables calendaires.** `hour_local` fournit l'heure de New York avec son décalage, ce qui distingue les deux « 01:00 ».
- **Météo.** Demander Open-Meteo en UTC, sur l'intervalle UTC du mois local. La température est une valeur instantanée, mais les [précipitations sont le cumul de l'heure **précédente**](https://open-meteo.com/en/docs/historical-weather-api). Pour l'heure `[h, h + 1 h[`, prendre donc la température à `h` et les précipitations horodatées `h + 1 h`. La requête doit inclure une heure de plus en fin de période.
- **Usage prédictif.** Cette météo est observée. Pour évaluer une prévision H+1, M3 doit utiliser une prévision disponible à l'heure de décision.

### 3.4 Reprise après échec

- Chaque écriture Delta est atomique : une tâche interrompue laisse la version précédente lisible.
- Chaque tâche est idempotente ; Airflow peut donc la relancer. Nombre et délai des relances à fixer au J2.
- Une seule exécution du DAG à la fois, pour éviter deux écritures concurrentes et la saturation mémoire.
- Le téléchargement passe par un fichier `.part`, renommé seulement si la taille reçue est correcte (déjà en place). Les exports suivront le même principe.
- Un contrôle de qualité bloquant arrête le DAG **avant** Gold : les consommateurs gardent la dernière version valide.
- L'historique Delta permet de revenir à une version antérieure tant que `VACUUM` ne l'a pas supprimée. Conservation : 7 jours par défaut, purge manuelle par `make vacuum` ([`lakehouse.md`](lakehouse.md), section 6).

### 3.5 Reproductibilité

L'environnement se lance avec `make up-spark` et `make up-airflow`, se vérifie avec `make smoke` et `make test`. Tous les jobs et tests tournent dans l'image `bikeflow/spark:3.5.3-delta3.2.1`. Un mois se télécharge avec `python scripts/download_trips.py AAAAMM`. Des cibles `make` pour lancer chaque couche seront ajoutées avec les jobs du J2.

## 4. Volumétrie et dimensionnement

### 4.1 Volumes mesurés

| Mesure | Janvier 2025 (M1) | Novembre 2026 (M2) |
|---|---:|---:|
| Trajets | 2 124 475 | 3 729 718 |
| Archive ZIP | 414,2 Mo | 232,8 Mo |
| CSV décompressés | 414,2 Mo (3 fichiers) | 737,2 Mo (4 fichiers) |
| Stations distinctes dans les trajets | 2 277 | 2 448 |
| Trajets par jour | non mesuré | médiane 134 012 (de 14 775 à 178 213) |

La taille des archives n'est pas comparable d'un mois à l'autre : celle de janvier 2025 n'est pratiquement pas compressée. Comparer les lignes ou les CSV. Météo : 744 heures par mois local de 31 jours, environ 22 Ko de JSON, donc négligeable. Un instantané `station_information` pèse 1,36 Mo.

### 4.2 Projection

Hypothèse de calcul : chaque mois ressemble à novembre 2026. Il s'agit de multiplications, pas de mesures.

| Historique | Trajets | ZIP seuls | ZIP + CSV | Lignes `gold.hourly` |
|---|---:|---:|---:|---:|
| 1 mois | 3,7 M | 0,23 Go | 0,97 Go | 1,76 M |
| 3 mois | 11,2 M | 0,70 Go | 2,91 Go | 5,3 M |
| 12 mois | 44,8 M | 2,79 Go | 11,64 Go | 21,4 M |

Les lignes Gold correspondent à 2 443 stations (2 448 moins 5 internes) multipliées par le nombre d'heures. Leur nombre dépend donc du réseau et de la période, pas du trafic.

**Croissance.** Novembre 2026 compte 1,76 fois plus de trajets que janvier 2025, mais ces deux mois diffèrent par la saison autant que par l'année : aucun taux de croissance ne peut en être déduit. Mesurer le même mois sur deux années, ainsi qu'un mois d'été.

### 4.3 Ressources

- **Mémoire.** Le conteneur Spark est limité à 4 Go, dont 2 Go pour le driver, avec 8 partitions de shuffle. Mesuré : le profilage complet d'un mois passe dans cette configuration en environ 2 min. Le conteneur est partagé avec M3 et M4 : ne pas lancer un gros batch pendant le streaming.
- **Disque : première contrainte.** Relevé le 22/12/2026 avec `df -h` : 3,5 Go libres sur 32 Go dans le Codespace. Trois mois en ZIP + CSV (2,91 Go) ne laisseraient presque rien aux tables Delta. Proposition : supprimer les CSV décompressés après contrôle de Bronze et garder les ZIP.
- **Nombre de mois.** Un mois pour le J2. Ensuite, plusieurs mois consécutifs, à fixer avec M3 : les décalages à 168 h sont nuls pendant les 7 premiers jours d'historique, et un seul mois ne permet pas de juger la saisonnalité.

**Reste à mesurer au J2 :** taille des tables Bronze, Silver et Gold en Delta, durée de chaque job, pic mémoire, taille des fichiers par partition, coût du `MERGE` avec plusieurs mois chargés (la clé `trip_id` seule ne permet pas d'écarter des partitions `start_date`).

## 5. Qualité des données

### 5.1 Règles de `silver.trips`

Une ligne qui enfreint au moins une règle part en quarantaine.

| Code | Règle de rejet | Novembre 2026 |
|---|---|---:|
| `TRIP_ID_NULL` | Identifiant absent | 0 |
| `TIME_NULL` | Départ ou arrivée absent ou illisible | 0 |
| `DURATION_NEGATIVE` | Durée négative après correction du changement d'heure | 0 (1 137 avant) |
| `DURATION_GT_24H` | Durée supérieure à 24 h | 824 |
| `RIDEABLE_TYPE_INVALID` | Type de vélo absent ou inconnu | 0 |
| `MEMBER_CASUAL_INVALID` | Type d'usager absent ou inconnu | 0 |
| `COORD_OUT_OF_RANGE` | Latitude hors [40,4 ; 41,1] ou longitude hors [−74,4 ; −73,6] | 0 |

**Bilan : 824 lignes rejetées (0,022 %), 3 728 894 conformes.** S'y ajoute l'unicité de `trip_id`, assurée par la déduplication et le `MERGE`.

### 5.2 Taux observés

| Contrôle | Janvier 2025 (M1) | Novembre 2026 (M2) | Traitement |
|---|---:|---:|---|
| Doublons d'identifiant | 0 | 0 | Garder une seule ligne, compter |
| Station de départ absente | 564 (0,03 %) | 1 856 (0,050 %) | Conserver, départ non compté dans Gold |
| Station d'arrivée absente | 4 322 (0,20 %) | 12 279 (0,329 %) | Conserver, arrivée non comptée dans Gold |
| Durée inférieure à 60 s | 0 | 1 | Conserver et signaler |
| Durée supérieure à 3 h | 1 010 (0,048 %) | 3 292 (0,088 %) | Conserver jusqu'à 24 h |
| Durée supérieure à 24 h | 288 (0,014 %) | 824 (0,022 %, max. 26 h) | Rejeter |

Durées de janvier 2025 : mesures de M1, données dans la revue de la [PR #25](https://github.com/khadija-ait18/bikeflow/pull/25). Celles de novembre sont calculées après la correction du changement d'heure (3.3) ; sur les valeurs brutes, on compterait 3 286 trajets de plus de 3 h et 819 de plus de 24 h. Les lignes de plus de 3 h incluent celles de plus de 24 h.

Un trajet dont une seule extrémité est connue reste utile : chaque départ et chaque arrivée est compté séparément.

### 5.3 Gestion des rejets

- La quarantaine conserve la ligne brute, la liste des codes, le mois source et la date de chargement.
- Équation de contrôle : lignes Bronze = lignes Silver du lot + quarantaine + doublons écartés.
- Le chargement échoue au-delà de **1 % de rejets par mois** (proposé). Le taux observé, 0,022 %, est environ 45 fois plus bas : le seuil détecte un changement de format, pas une dérive légère. À confirmer sur d'autres mois.
- Point à valider avec M3 : sur les 824 trajets de plus de 24 h, 796 n'ont pas de station d'arrivée (vélos non rendus). Leur départ a pourtant bien eu lieu et disparaît de Gold.

### 5.4 Correspondance des stations

L'identifiant des trajets correspond au `short_name` GBFS, jamais au `station_id` utilisé par `station.status.v1`.

| Mesure (GBFS du 21/12/2026) | Janvier 2025 | Novembre 2026 |
|---|---:|---:|
| Identifiants appariés par `short_name` | 2 112 / 2 277 (92,75 %) | 2 433 / 2 448 (99,39 %) |
| Avec repli par nom identique | à mesurer | 2 436 / 2 448 (99,51 %) |
| Extrémités renseignées appariées (`short_name`) | 95,20 % | 7 424 918 / 7 445 301 (99,73 %) |
| Trajets aux deux extrémités renseignées et appariées | 1 922 528 / 2 124 475 (90,49 %) | 3 695 777 / 3 729 718 (99,09 %) |

Les deux derniers taux ne se comparent pas entre eux : le premier compte chaque extrémité séparément, le second exige les deux et porte sur tous les trajets. Janvier 2025 : mesures de M1 (revue de la PR #25 et [validation des sources](data_validation.md)). En novembre, les 33 941 autres trajets ont une extrémité absente (13 814) ou une station non appariée (20 127).

Pour les stations appariées de novembre, les noms sont identiques et l'écart de position ne dépasse pas 32,9 m. Cela lève, pour ce mois, la réserve de M1 sur les noms et les coordonnées.

| Cas (novembre 2026) | Nombre | Traitement |
|---|---:|---|
| Stations internes (`SYS…`, `Shop Morgan`, `1234.56`) | 5 | Conservées en Silver, exclues de Gold |
| Stations publiques sans correspondance | 7 (19 111 extrémités de trajet) | Conservées dans Gold sous leur identifiant historique ; ni capacité ni état temps réel. Aucune fusion automatique avec la station voisine. |
| Stations GBFS sans trajet | 87 | Absentes de Gold ; à afficher « sans historique » |

Le mois le plus ancien est le moins bien apparié : archiver un instantané GBFS par mois. Pour les mois passés, cet instantané n'existe pas et le taux restera plus bas.

## 6. Contraintes légales

Lecture par l'équipe des textes en ligne le 22/12/2026 ; ce n'est pas un avis juridique.

### 6.1 Trajets Citi Bike

Le [Citi Bike Data License Agreement](https://citibikenyc.com/data-sharing-policy) accorde une licence non exclusive et gratuite.

| Le texte prévoit | Conséquence pour BikeFlow |
|---|---|
| Autorisé : accéder, reproduire, analyser, modifier, utiliser les données et les distribuer **dans** un produit ou service, à toute fin licite | Lakehouse, modèles et tableau de bord sont possibles |
| Interdit : publier les données comme **jeu autonome** ; admis comme source d'analyses ou de rapports non commerciaux (2b) | Ni CSV, ni Silver dans le dépôt, qui est **public** |
| Interdit : passer par une autre interface que celle fournie, ou extraire des données par *data mining* (2c, 2e) | Utiliser seulement les archives officielles. La portée de 2e pour un usage statistique est à faire confirmer. |
| Interdit : rapprocher les données de l'identité des clients (2f) | Aucun croisement nominatif |
| Interdit : suggérer une affiliation ou utiliser les marques sans autorisation (2g, 2h) | Mention de non-affiliation, aucun logo |
| Données sans garantie, licence révocable à tout moment | Conserver le manifeste et suivre la page de la licence |

**Point à valider :** `contracts/samples/` contient 1 680 lignes d'agrégats calculés sur de vrais trajets (5 stations, 14 jours). Elles sont présentées comme matériau de test, avec source et licence. L'équipe doit confirmer ce choix, car les conventions du dépôt n'autorisent que des fichiers fictifs. Solution de repli : des valeurs synthétiques.

### 6.2 Météo Open-Meteo

Les [conditions](https://open-meteo.com/en/terms) de l'accès gratuit imposent un usage non commercial, moins de 10 000 appels par jour, 5 000 par heure et 600 par minute, et la licence CC-BY 4.0. Il faut donc créditer Open-Meteo dans le tableau de bord et les rapports, et indiquer que les données ont été transformées. Un seul point météo pour tout le réseau : une requête historique par mois suffit.

### 6.3 Données personnelles (loi 09-08)

- Aucun des 13 champs n'identifie directement une personne : ni nom, ni identifiant d'abonné, ni âge, ni genre. `ride_id` désigne un trajet et `member_casual` une catégorie.
- **Risque résiduel :** l'origine, la destination et l'heure précises d'un trajet peuvent aider à reconnaître quelqu'un par recoupement. Les coordonnées restent donc en Silver ; Gold et le tableau de bord n'exposent que des agrégats par station et par heure.
- **Limite de l'agrégation :** un compte de 1 à une station peu fréquentée décrit encore un seul trajet. À garder en tête avant toute publication détaillée.
- **Pseudonymisation :** non nécessaire aujourd'hui. Si un identifiant de personne apparaissait, le retirer dès l'ingestion ou, à défaut, le remplacer par un HMAC à clé secrète conservée hors de Git. Un hachage simple ne suffit pas, car il peut être retrouvé par essais.
- L'équipe doit confirmer avec l'encadrement si une formalité auprès de la CNDP est requise.

### 6.4 Données non versionnées

`data/`, CSV, ZIP, Parquet, `_delta_log` et `.env` sont exclus par `.gitignore`. Le dépôt ne contient que les scripts de téléchargement, les mesures agrégées et de petits fichiers de test.

## 7. Contrats d'interface

| Contrat | Clé unique | Contenu | Consommateurs | Statut |
|---|---|---|---|---|
| [`silver.trips`](../contracts/silver.trips/README.md) | `trip_id` | 13 champs : trajet nettoyé, UTC, stations nullables, durée | M2 (Gold), M3 (analyses) | Publié (PR #20 fusionnée) |
| [`gold.hourly`](../contracts/gold.hourly/README.md) | (`station_id`, `hour_start`) | 13 champs : départs, arrivées, météo, 6 décalages | M3 (prévision), M4 (tableau de bord) | Publié (PR #20 fusionnée) |
| [Correspondance des stations](station_mapping.md) | `trip_station_id` | `station_id` GBFS, nom, coordonnées, capacité | M1 (rejeu), M2, M3, M4 (carte) | Documentée, contrat à écrire |

Règles communes :

- Un consommateur ne lit que ce que décrit le contrat. Toute modification passe par une PR relue par les consommateurs ; un changement incompatible crée une nouvelle version.
- `station_id` désigne le `short_name` dans Silver et Gold, mais l'identifiant GBFS dans `station.status.v1`. **Toute jointure entre les deux passe par la table de correspondance.**
- Un décalage nul signifie « historique absent », jamais « zéro trajet ».
- `temperature` et `precipitation` restent nulles tant que la jointure météo n'est pas livrée.

## 8. Critères de validation

| Test | Exigences | Vérification | Résultat attendu | État |
|---|---|---|---|---|
| M2-T01 | EF01 | `download_trips.py 202611`, lecture du manifeste | 4 CSV, 3 729 718 lignes, SHA-256 enregistrés | Vérifié |
| M2-T02 | EF02 | Compter Bronze et comparer au manifeste | Égalité, 13 colonnes en texte | **Vérifié** le 24/12/2026 : 3 729 718 = 3 729 718 ; contrôle intégré au job, schéma testé |
| M2-T03 | EF04, contrats | `make test` (`test_contracts_m2.py`) | Exemples valides acceptés, invalides rejetés, schéma Spark aligné | Tests écrits, PR #20 |
| M2-T04 | EF05 | `make test` (`test_quality_issues.py`) | Codes attendus, y compris pour les valeurs nulles | Tests écrits, PR #20 |
| M2-T05 | EF05, EF12 | Rapport de novembre 2026 | 824 rejets, 3 728 894 conformes, équation du 5.3 respectée | **Vérifié** le 24/12/2026 par le job : 824 rejets, 3 728 894 lignes écrites, 0 doublon, équation respectée |
| M2-T06 | ET01, ET03 | `make test` (`test_delta_io.py`) : deux `MERGE` du même lot | Même nombre de lignes | Tests écrits, PR #20 (10 000 lignes) |
| M2-T07 | ET03 | Charger deux fois un mois complet, comparer comptes et valeurs hors `ingest_date` | Aucune différence en Bronze, Silver, quarantaine et Gold | **Partiel** : vérifié le 24/12/2026 pour Bronze, Silver et quarantaine (mêmes comptes, mêmes empreintes de valeurs) ; Gold à faire |
| M2-T08 | ET04 | Test unitaire sur le 1ᵉʳ novembre et sur un changement d'heure de mars | 0 durée négative, `hour_local` correct | **Partiel** : conversion UTC du 1ᵉʳ novembre testée (`test_lakehouse_jobs.py`) ; `hour_local` ce jour-là et mars à tester |
| M2-T09 | EF07 | Compter Gold ; comparer la somme des départs à Silver | Stations × heures, clé unique, totaux égaux sur le périmètre | À faire avec le job Gold |
| M2-T10 | EF08 | Recalcul indépendant des décalages, y compris à la jonction de deux mois | Égalité ; nul seulement avant le début de l'historique | Vérifié sur l'échantillon ; jonction à tester |
| M2-T11 | EF09 | Test avec une averse fictive horodatée `h + 1 h` | Cumul affecté à l'heure `h` | À faire avec la jointure météo |
| M2-T12 | EF06 | Recalculer la table de correspondance | 99,39 % pour novembre avec le même instantané GBFS | Mesuré |
| M2-T13 | EF10 | Lire l'export avec pandas, sans Spark | Schéma et nombre de lignes identiques à Gold | À planifier |
| M2-T14 | EF11, ET05 | Interrompre chaque tâche du DAG puis relancer | Résultat identique à une exécution sans panne | À planifier |
| M2-T15 | EF11 | Injecter plus de 1 % de lignes invalides | DAG arrêté avant Gold, ancienne version lisible | À planifier |
| M2-T16 | ET06 | Clone neuf, puis `make up-spark`, `make smoke`, `make test` | Aucun échec | À rejouer sur `main` |
| M2-T17 | ET07 | Mesurer durée, pic mémoire et tailles Delta sur un mois | Pas d'`OOMKilled` ; valeurs reportées dans [`lakehouse.md`](lakehouse.md) | **Partiel** : Bronze 41 à 43 s, 197,5 Mo ; Silver 251 à 289 s, 171,5 Mo ; pic 2,80 Gio sur 4, aucun `OOMKilled`. Gold à mesurer |
| M2-T18 | ET08 | `git ls-files` comparé aux exclusions du 6.4 | Aucun fichier brut ni secret | À chaque PR |

Les préfixes « M2- » sont omis dans la colonne Exigences. « Partiel » : une partie de l'exigence reste à vérifier. Les jobs Bronze et Silver sont couverts par `tests/test_lakehouse_jobs.py` ; mesures détaillées dans [`lakehouse.md`](lakehouse.md), section 5.

## 9. Risques et limites

| Risque ou limite | Effet | Réponse |
|---|---|---|
| Disque du Codespace presque plein | Chargement impossible au-delà de quelques mois | Supprimer les CSV après Bronze, limiter l'historique Delta, mesurer avant d'ajouter un mois |
| Mémoire Spark partagée par M2, M3 et M4 | `OOMKilled` | Un mois à la fois, une seule exécution, pas de `.toPandas()` sur une grosse table |
| Airflow ne peut pas encore lancer Spark : pas de PySpark dans son image ni d'accès au conteneur Spark | DAG batch bloqué | Choisir le mécanisme au début du J2 |
| Changement de format de la source (`ride_id` a déjà changé) | Rejets massifs ou erreurs silencieuses | Lecture en texte, contrôle des en-têtes, seuil de rejet |
| Stations déplacées ou renumérotées | Séries coupées, capacité absente | Instantané GBFS mensuel, liste des non-appariés |
| Archives publiées après la fin du mois | Pas de décalages récents pour l'heure courante | Évaluer la prévision sur l'historique ou en rejeu |
| Demande latente non observée | Un 0 peut signifier « pas de demande » ou « pas de vélo » | Présenter les comptes comme demande **servie** |
| Un seul point météo | Variations locales ignorées | Limite assumée et documentée |
| Règles établies sur un seul mois profilé en détail | Seuils peut-être inadaptés | Profiler un mois d'été et un mois de mars |

## 10. Validation J1 et points ouverts

| Point | Proposition de M2 | Avec qui |
|---|---|---|
| Mois de référence commun (janvier 2025 pour M1, novembre 2026 pour M2) | **Décision retenue :** novembre 2026, mieux apparié à GBFS. Janvier 2025 reste la période de comparaison. | M1, M3 |
| Nombre de mois d'historique | À fixer après mesure des tailles Delta | M3 |
| Définition de H+1 | **Décision retenue :** `[t, t + 1 h[`, `t` étant l'heure de décision. Le décalage à 1 h est alors connu à la décision. | M3 |
| Lecture de Gold par le tableau de bord | Export Parquet | M4 |
| Noms, coordonnées et capacités demandés par M4 | Table de correspondance exportée | M4 |
| Contrats à aligner sur 3.1 et 3.2 | **Fait au J2 :** `start_date` ajouté à `silver.trips`, `hour_date` à `gold.hourly`, partitionnement et `lakehouse/bronze/README.md` corrigés | M2, M3, M4 |
| Seuil de rejet de 1 % et trajets de plus de 24 h | Confirmer au J2 | M3 |
| 7 stations publiques sans correspondance | Garder l'identifiant historique | M3 |
| Flux Kafka vers Bronze, annoncé dans `contracts/README.md` | À confirmer ou à retirer | M1, M4 |
| Emplacement du code : `src/batch/` dans l'issue #9, `lakehouse/` dans le dépôt | Garder `lakehouse/` | Équipe |

J1 valide les spécifications. Les jobs, les mesures manquantes et les tests marqués « J2 » seront livrés aux jalons suivants.

## Références

- Projet : [profilage des trajets](profilage_trips.md), [architecture](architecture.md), [validation des sources](data_validation.md), [infrastructure](infra.md), [problématique](problem_statement.md)
- [Delta Lake — `replaceWhere`](https://docs.delta.io/delta-batch/#overwrite-rows-matching-a-predicate-with-replacewhere) et [`MERGE`](https://docs.delta.io/delta-update/)
- [Citi Bike — Data License Agreement](https://citibikenyc.com/data-sharing-policy)
- [Open-Meteo — Conditions](https://open-meteo.com/en/terms) et [archives météo](https://open-meteo.com/en/docs/historical-weather-api)
