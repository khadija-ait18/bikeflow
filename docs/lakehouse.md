# Lakehouse : tables Bronze et Silver des trajets

**J2 · M2 · [Issue #9](https://github.com/khadija-ait18/bikeflow/issues/9).** Chargement batch de
l'historique Citi Bike en Delta Lake. Gold (`gold.hourly`) viendra ensuite.

```
data/raw/trips/AAAAMM/  ──make bronze──►  bronze/trips  ──make silver──►  silver/trips
 CSV + manifest.json                       texte brut               ├──►  silver/trips_rejected
                                                                    └──►  _reports/*.json
```

Toutes les tables sont sous `data/lakehouse/`, jamais dans git.

## 1. Commandes

```bash
python scripts/download_trips.py 202611   # une fois par mois : archive, CSV, manifeste
make bronze MONTH=202611
make silver MONTH=202611
make vacuum                               # purge les versions de plus de 7 jours (section 6)
```

Les cibles lancent un conteneur Spark jetable. Dans un conteneur Spark déjà démarré, par exemple
depuis Airflow :

```bash
python -m lakehouse.bronze.ingest_trips --month 202611
python -m lakehouse.silver.build_trips  --month 202611
```

Le code de sortie est différent de 0 en cas d'échec. Un seul chargement à la fois.

## 2. Bronze : `bronze/trips`

Table interne à M2, sans contrat. Schéma : `BRONZE_TRIPS` dans `lakehouse/schemas.py`.

| Colonne | Type | Contenu |
|---|---|---|
| 13 colonnes du CSV | string | Valeurs d'origine, sans `trim` ni conversion. Un champ vide du CSV devient null. |
| `_source_file` | string | Nom du fichier CSV |
| `_ingest_ts` | timestamp (UTC) | Heure du chargement |
| `_ingest_month` | string | Mois du **fichier** (`AAAAMM`), colonne de partitionnement |
| `_manifest_sha256` | string | SHA-256 de l'archive ZIP, lu dans `manifest.json` |

**Contrôles avant écriture :** noms et tailles des CSV conformes au manifeste, en-têtes identiques
aux 13 colonnes attendues, nombre de lignes égal à celui du manifeste. Au moindre écart, le job
s'arrête et la table ne change pas.

## 3. Silver : `silver/trips`

Contrat : [`silver.trips`](../contracts/silver.trips/README.md), 14 colonnes. Le J2 ajoute
`start_date`, date UTC de `start_time`. La transformation est celle du J1 (`to_silver`), y compris
la correction du changement d'heure.

### Règles de qualité

Une ligne qui enfreint au moins une règle va dans `silver/trips_rejected`.

| Code | Règle de rejet |
|---|---|
| `TRIP_ID_NULL` | Identifiant absent |
| `TIME_NULL` | Départ ou arrivée absent ou illisible |
| `DURATION_NEGATIVE` | Durée négative après correction du changement d'heure |
| `DURATION_GT_24H` | Durée supérieure à 24 h |
| `RIDEABLE_TYPE_INVALID` | Type de vélo absent ou inconnu |
| `MEMBER_CASUAL_INVALID` | Type d'usager absent ou inconnu |
| `COORD_OUT_OF_RANGE` | Latitude hors [40,4 ; 41,1] ou longitude hors [−74,4 ; −73,6] |

- **Quarantaine :** ligne Bronze d'origine, `rules` (liste des codes) et `rejected_date`.
- **Doublons :** une seule ligne par `trip_id`, choisie de façon reproductible ; les autres sont comptées.
- **Équation de contrôle :** lignes lues = lignes écrites + rejetées + doublons écartés. Elle
  suppose qu'aucun autre fichier n'a livré de trajet parti ce mois-là (section 4).
- **Seuil :** au-delà de 1 % de rejets, le job échoue avant de toucher à Silver et à la quarantaine.

### Rapport qualité

Un fichier par exécution, `_reports/silver_trips_<mois>_<horodatage>.json` : lignes lues, écrites
(insérées et mises à jour), supprimées, rejetées par règle, doublons, taux de rejet, lignes gardées
mais signalées (station absente, durée < 60 s), durée. Un dépassement du seuil produit aussi un
rapport, avec `"statut": "echec"`.

## 4. Partitionnement et idempotence

| Table | Partition | Écriture | Relancer un mois |
|---|---|---|---|
| `bronze/trips` | `_ingest_month` | `replaceWhere` | remplace la partition du mois |
| `silver/trips_rejected` | `_ingest_month` | `replaceWhere` | remplace la partition du mois |
| `silver/trips` | `start_date` | `MERGE` sur `trip_id` | met à jour, insère, supprime les trajets retirés |

**Suppression des trajets retirés.** Un trajet absent d'une archive republiée, ou devenu non
conforme, est supprimé par `whenNotMatchedBySource`. La suppression est bornée au mois du fichier,
qui suit l'heure de New York : pour 202611, `start_time` dans
`[2026-11-01T04:00Z, 2026-12-01T05:00Z[`. Un filtre par mois UTC effacerait les départs du
31 octobre au soir, livrés par le fichier d'octobre.

**Trajets livrés par le fichier d'un autre mois.** S'il en existe dans Bronze, ils sont ajoutés au
lot du `MERGE` pour ne pas être supprimés à tort. Tous les trajets du fichier de novembre 2026
sont partis en novembre.

**Bronze d'abord.** Si le mois est absent de Bronze, `make silver` échoue : un lot vide effacerait
le mois entier. Chaque écriture Delta est atomique, mais `trips` et `trips_rejected` sont écrites
l'une après l'autre : après une interruption, relancer le job les réaligne.

### Fuseau horaire de la session : UTC

`spark_session()` (`lakehouse/jobs.py`) fixe `spark.sql.session.timeZone` à `UTC`. Bronze, Silver,
`make vacuum`, `make station-mapping`, l'échantillon Gold et les tests (`tests/conftest.py`) passent
tous par cette fonction. Un nouveau job doit l'utiliser aussi, au lieu de `SparkSession.builder`.

- **Pourquoi c'est nécessaire.** `to_date`, `date_trunc` et la lecture d'un horodatage en texte
  dépendent du fuseau de la session. Avec une session à l'heure de New York, Silver enregistre un
  `start_time` décalé de 4 ou 5 h, et Gold, à partir d'un Silver correct, met la date locale dans
  `hour_date`. Aucune erreur ne s'affiche.
- **Pourquoi dans le code.** `docker/spark/spark-defaults.conf` contient déjà ce réglage, mais il ne
  vaut que dans notre image Docker. Le code l'impose partout, même si cette configuration change.
- **Pourquoi UTC.** Aucune heure n'y est répétée ni sautée, et tous les contrats sont en UTC.
  L'heure de New York n'intervient qu'à la conversion des CSV, à la borne des mois et dans
  `hour_local`.

| Départ à New York | `start_time` (UTC) | `start_date` | `hour_date` |
|---|---|---|---|
| 15/10/2026 23:30 (été, UTC−4) | 2026-10-16T03:30Z | 2026-10-16 | 2026-10-16 |
| 10/11/2026 23:30 (hiver, UTC−5) | 2026-11-11T04:30Z | 2026-11-11 | 2026-11-11 |

Ces deux cas sont testés. Pour une analyse par jour **local**, partir de `hour_local`, pas de
`hour_date`.

## 5. Mesures sur novembre 2026 (M2-T07)

Exécution réelle du 24/12/2026 dans le Codespace (4 cœurs, driver de 2 Go), chaque job lancé deux
fois de suite, sans autre conteneur Spark actif.

| Mesure | 1ʳᵉ exécution | 2ᵉ exécution |
|---|---:|---:|
| **Bronze** : lignes (manifeste : 3 729 718) | 3 729 718 | 3 729 718 |
| Bronze : durée du job | 40,7 s | 43,2 s |
| **Silver** : lignes dans la table | 3 728 894 | 3 728 894 |
| Silver : insérées / mises à jour / supprimées | 3 728 894 / 0 / 0 | 0 / 3 728 894 / 0 |
| Silver : lignes rejetées | 824 (0,022 %) | 824 (0,022 %) |
| Silver : doublons écartés | 0 | 0 |
| Silver : durée du job | 250,8 s | 288,6 s |
| Pic mémoire du conteneur, Bronze / Silver | 2,45 / 2,56 Gio | 2,47 / 2,80 Gio |

Les durées excluent le démarrage du conteneur et de Spark (environ 5 s). Le pic mémoire est relevé
par échantillonnage (`docker stats`), pour une limite de 4 Gio.

**Même contenu, pas seulement mêmes comptes.** Une empreinte de toutes les colonnes, hors dates de
chargement, est identique entre les deux versions Delta de `bronze/trips`, `silver/trips` et
`silver/trips_rejected`.

**Rejets par règle :** 824 pour `DURATION_GT_24H`, 0 pour les six autres, comme au profilage du J1.
**Lignes gardées mais signalées :** 1 856 sans station de départ, 11 483 sans station d'arrivée,
1 de moins de 60 s.

| Taille | Fichiers | Version active | Sur disque après deux exécutions |
|---|---:|---:|---:|
| `bronze/trips` | 6 | 197,5 Mo | 395,0 Mo |
| `silver/trips` | 31 | 171,5 Mo | 343,0 Mo |
| `silver/trips_rejected` | 1 | 0,07 Mo | 0,14 Mo |
| **Total** | 38 | **369,1 Mo** | **738,2 Mo** |

**Partitions par jour de `silver/trips` :** 31 partitions, un fichier chacune.

| | Lignes | Taille |
|---|---:|---:|
| Plus petite (1ᵉʳ décembre UTC, 5 heures) | 19 368 | 0,99 Mo |
| Plus petit jour complet (26 novembre) | 28 793 | 1,46 Mo |
| Médiane | 124 518 | 6,0 Mo |
| Plus grande (4 novembre) | 175 345 | 7,9 Mo |

## 6. Conservation et `VACUUM`

Chaque relance laisse l'ancienne version sur le disque : on peut la relire (`versionAsOf`) ou y
revenir (`RESTORE`). `make vacuum` supprime les fichiers sortis de la version active depuis plus de
`RETAIN_HOURS`, dans `bronze/trips`, `silver/trips` et `silver/trips_rejected`. Les données actuelles
ne changent pas.

| Commande | Effet |
|---|---|
| `make vacuum` | Conserve 168 h (7 jours) : valeur par défaut |
| `make vacuum RETAIN_HOURS=720` | Conserve 30 jours |
| `make vacuum RETAIN_HOURS=24` | **Refusé** : moins de 168 h |
| `make vacuum RETAIN_HOURS=24 FORCE=1` | Conserve 24 h, contrôle de sécurité de Delta levé |

**Politique.** Garder 7 jours. Lancer `make vacuum` à la main, après avoir contrôlé le dernier
chargement ; aucun job ne le fait. Le ZIP et son manifeste restent la source : tant qu'ils sont
conservés, un mois peut toujours être rechargé.

> **Attention, une rétention de moins de 168 h est risquée.**
>
> - Un job en cours peut perdre les fichiers qu'il lit ou vient d'écrire : lecture en échec, ou table
>   corrompue. N'utiliser `FORCE=1` que si aucun autre job (Airflow, M3, M4) n'utilise ces tables.
> - Les versions purgées sont perdues : plus de relecture ni de `RESTORE` avant cette limite. Avec
>   `RETAIN_HOURS=0`, seule la version active reste.
>
> Ne l'envisager que si le disque manque, par exemple après plusieurs relances le même jour : la purge
> à 168 h ne libère alors rien.

## 7. Limites

- **Petits fichiers.** Environ 6 Mo par jour. Chaque partition n'a déjà qu'un fichier : `OPTIMIZE`
  n'y changerait rien. Seule une partition plus large (le mois) donnerait de plus gros fichiers.
- **Espace disque.** Chaque relance ajoute une copie du mois, environ 370 Mo, gardée dans
  l'historique Delta jusqu'à `make vacuum` (section 6). Il
  restait 2,5 Go libres après ces mesures.
- **Coût du `MERGE`.** Il réécrit tout le mois, même sans changement, et la clé `trip_id` seule ne
  permet pas d'écarter des partitions. Durée à mesurer avec plusieurs mois chargés.
- **Trajet livré par le fichier d'un autre mois, puis retiré.** Il reste dans Silver, car la
  suppression est bornée au mois traité.
- **Un seul mois chargé.** Le seuil de 1 % et le passage à l'heure d'été de mars restent à vérifier.
- **Second passage de l'heure répétée.** Un trajet entièrement situé dans cette heure reste décalé
  d'une heure, sans moyen de le détecter (voir le contrat).
- **Airflow.** Les commandes sont prêtes, mais son image ne peut pas encore lancer Spark.

## 8. Tests

`make test` ; la purge est couverte par `tests/test_vacuum.py`, les jobs par `tests/test_lakehouse_jobs.py`, sur un petit mois fictif :
schéma Bronze, deux exécutions successives, règle de chaque rejet, trajet retiré d'une archive
republiée, frontière entre octobre et novembre, session en UTC, départ à 23 h 30, conformité au contrat, échecs sans modification
des tables.
