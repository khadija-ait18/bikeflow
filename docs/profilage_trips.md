# Profilage des trajets Citi Bike — novembre 2026

**J1 · M2.** Notebook : [`notebooks/02_profilage_trips.ipynb`](../notebooks/02_profilage_trips.ipynb).
Résumé machine : `data/reference/profilage_trips_202611.json` (non versionné).

## 1. Source et téléchargement

| | |
|---|---|
| Fichier | [`202611-citibike-tripdata.zip`](https://s3.amazonaws.com/tripdata/202611-citibike-tripdata.zip) (NYC, pas `JC-`) |
| Pourquoi ce mois | Dernier mois NYC publié dans le [répertoire officiel](https://s3.amazonaws.com/tripdata/index.html) au 21/12/2026 (mis en ligne le 07/12/2026). Complet : 30 jours, du 1ᵉʳ à 00:00 au 30 à 23:59 (heure locale). |
| Archive | 232,8 Mo, sha256 `4e3bd07c…8e7275` |
| CSV | 4 fichiers (`-part1` à `-part4`), 737,2 Mo, en-têtes identiques |
| Lignes | **3 729 718** (lignes physiques = lignes lues par Spark : aucun champ multiligne) |
| Licence | Citi Bike Data License Agreement |
| Commande | `python scripts/download_trips.py 202611` → `data/raw/trips/202611/` + `manifest.json` |

L'archive est plus petite que celle de novembre 2025 (667 Mo). Une cause identifiée : `ride_id`
est passé de 16 caractères hexadécimaux à un nombre décimal ; le nombre de lignes de 2025 n'a pas
été comparé. La complétude a été vérifiée directement (30 jours, profil journalier régulier).

**Moteur : Spark.** DuckDB n'est pas dans l'image commune ; Spark est le moteur de
Bronze/Silver/Gold, donc profiler avec lui valide dès maintenant la lecture des CSV et la
conversion de fuseau (`lakehouse/silver/trips_transform.py`) utilisées ensuite. Notebook complet
en environ 2 min dans le conteneur (driver 2 Go).

## 2. Schéma et types réels

| Colonne | Inféré par Spark | Type retenu (Silver) | Remarque |
|---|---|---|---|
| `ride_id` | bigint | **string** | 13 à 19 chiffres ; identifiant, à la limite de la plage d'un long |
| `rideable_type` | string | string | `classic_bike`, `electric_bike` |
| `started_at`, `ended_at` | timestamp | timestamp UTC | `yyyy-MM-dd HH:mm:ss.SSS`, **heure locale de New York sans fuseau** |
| `start/end_station_name` | string | — (référence) | non repris dans Silver ; 0 identifiant avec plusieurs noms |
| `start/end_station_id` | string | **string** | `NNNN.NN`, mais aussi `6131.1`, `NNNN.NN_`, `JCnnn`, `HBnnn`, `SYSnnn`, `Shop Morgan ` |
| `start/end_lat/lng` | double | double | 2 à 15 décimales |
| `member_casual` | string | string | `member`, `casual` |

L'inférence est trompeuse : elle n'a mis les identifiants de station en `string` que grâce aux
valeurs non numériques ; une lecture en nombre confondrait `6131.1` et `6131.10`.

## 3. Qualité

| Contrôle | Résultat |
|---|---|
| Valeurs manquantes | `start_station_id`/`name`/`lat`/`lng` : 1 856 (0,050 %) ; `end_station_id` : 12 279 (0,329 %) ; `end_station_name` : 10 690 (0,287 %) ; `end_lat`/`lng` : 12 264 (0,329 %) ; autres colonnes : 0 |
| Doublons de `ride_id` | **0** (3 729 718 distincts) ; 0 ligne entièrement dupliquée |
| Horodatages illisibles | 0 |
| Durées négatives (brutes) | 1 137, **toutes** au 1ᵉʳ nov. entre 01:00 et 01:59 (heure répétée), de −3 536 s à −84 s → **0 après conversion UTC corrigée** |
| Durées < 60 s | 1 (Citi Bike filtre déjà les trajets très courts) |
| Durées > 3 h | 3 292 |
| Durées > 24 h | **824** (0,022 %), max 93 596 s (26 h) ; 796 sans station d'arrivée : vélos non rendus clôturés vers 25 h → rejetés en Silver |
| Quantiles de durée | médiane 520 s (8,7 min) ; p90 1 399 s ; p99 3 179 s ; p99,9 9 386 s |
| Coordonnées | toutes dans lat [40,611 ; 40,912], lng [−74,086 ; −73,832] ; aucun 0 |
| Sans station de départ | 1 856 (tous vélos électriques), sans coordonnées non plus |
| Sans station d'arrivée | 12 279 (11 437 électriques, 842 mécaniques) ; 15 avec coordonnées |
| Sans aucune station | 321 |
| Nom d'arrivée sans identifiant | 1 589 trajets (ex. « 48 St & Barnett Ave ») : identifiant perdu à la source, non reconstruit au J1 |
| Arrivée le mois suivant | 272 trajets |

Bilan des règles de `silver.trips` : **824 lignes rejetées (0,022 %)**, toutes pour
`DURATION_GT_24H` ; 3 728 894 conformes.

## 4. Dates et fuseau horaire

- Départs : `2026-11-01 00:00:01` → `2026-11-30 23:59:55` ; arrivées jusqu'au `2026-12-01 22:34`
  (valeurs brutes, heure locale).
- 30 jours présents ; de 14 775 trajets (26 nov., Thanksgiving) à 178 213 (4 nov.), médiane
  134 012.
- **Les horodatages sont en heure locale de New York**, sans décalage :
  1. en lisant les valeurs telles quelles, pointe du soir à 17 h (317 k départs) et pointe du
     matin à 8 h (250 k, contre 161 k à 7 h et 210 k à 9 h) : trajets domicile-travail. En UTC,
     ces pointes seraient à 22 h et 13 h ;
  2. les 1 137 durées négatives tombent exactement dans l'heure 01:00–01:59 du 1ᵉʳ novembre,
     répétée au passage EDT → EST.
- Conversion retenue : `to_utc_timestamp(…, 'America/New_York')`. Spark place l'heure ambiguë en
  EDT ; si l'arrivée ambiguë précède le départ, elle est décalée de +1 h. 10 313 trajets touchent
  cette heure ; ceux entièrement dans le second passage restent décalés d'une heure (limite
  documentée dans le contrat).

## 5. Stations, vélos, usagers

- **2 448 identifiants de station distincts** (2 393 au départ, 2 448 à l'arrivée).
- `rideable_type` : électrique **73,58 %**, mécanique 26,42 % (pas de `docked_bike`).
- `member_casual` : abonnés **84,23 %**, occasionnels 15,77 %.

| Rang | Départs | Trajets | Arrivées | Trajets |
|---|---|---|---|---|
| 1 | 6140.05 W 21 St & 6 Ave | 13 767 | 6140.05 W 21 St & 6 Ave | 13 796 |
| 2 | 6233.04 Pier 61 at Chelsea Piers | 12 330 | 6233.04 Pier 61 at Chelsea Piers | 12 344 |
| 3 | 6331.01 W 31 St & 7 Ave | 11 939 | 6331.01 W 31 St & 7 Ave | 11 937 |
| 4 | 5980.10 E 17 St & Broadway | 11 355 | 6492.08 9 Ave & W 33 St | 11 449 |
| 5 | 6492.08 9 Ave & W 33 St | 11 293 | 5980.10 E 17 St & Broadway | 11 441 |
| 6 | 6948.10 Broadway & W 58 St | 11 132 | 5905.12 Broadway & E 14 St | 11 114 |
| 7 | 5905.12 Broadway & E 14 St | 10 952 | 6948.10 Broadway & W 58 St | 11 015 |
| 8 | 6432.09 Park Ave & E 42 St | 10 664 | 6432.09 Park Ave & E 42 St | 10 733 |
| 9 | 6072.06 Greenwich Ave & 8 Ave | 10 055 | 6072.06 Greenwich Ave & 8 Ave | 10 212 |
| 10 | 5905.14 University Pl & E 14 St | 9 676 | 6364.07 6 Ave & W 33 St | 9 756 |

## 6. Correspondance avec GBFS

Détail : [`docs/station_mapping.md`](station_mapping.md). En bref : l'identifiant des trajets
correspond au champ GBFS **`short_name`** (0 correspondance avec `station_id`) ;
**99,39 %** des identifiants (2 433/2 448) et **99,73 %** des extrémités de trajet sont appariés
directement, 99,51 % avec le repli par nom.

## 7. Données personnelles (loi 09-08)

- Aucune colonne n'identifie une personne : ni nom, ni identifiant d'abonné, de carte ou de
  téléphone, ni âge ni genre (supprimés du format depuis 2021). Les seules colonnes « name » sont
  des noms de stations.
- `ride_id` identifie un trajet, pas une personne ; `member_casual` est une catégorie.
- Risque résiduel : origine et destination précises d'un trajet (coordonnées jusqu'à
  15 décimales pour les vélos électriques). Mesure : les coordonnées restent en Silver (accès
  équipe) ; Gold et le dashboard n'exposent que des agrégats par station et par heure.

## 8. Problèmes trouvés et décisions

1. **Heure locale sans fuseau + changement d'heure** → conversion UTC avec correction de
   l'heure répétée (`to_silver`), limite documentée.
2. **Identifiants à garder en texte** (`ride_id`, identifiants de station).
3. **Vélos non rendus** (> 24 h, 824) → quarantaine.
4. **Stations manquantes** (0,05 % au départ, 0,33 % à l'arrivée) → nullables en Silver, non
   comptées dans Gold.
5. **Stations internes** (`SYS016`, `SYS033`, `SYS038`, `Shop Morgan `, `1234.56`) → gardées en
   Silver, exclues de Gold.
6. **Stations disparues de GBFS** (7 stations publiques, 19 111 extrémités de trajet) → l'instantané GBFS
   du 21/12 ne suffit pas pour l'historique ; garder des instantanés datés.
7. **Image Docker** : `DataFrame.toPandas()` échouait (`No module named 'distutils'`, PySpark 3.5
   sous Python 3.12) → ajout de `setuptools==75.6.0` dans `requirements.txt` ; `make build`
   nécessaire pour toute l'équipe.
