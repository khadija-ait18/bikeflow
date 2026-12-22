# BikeFlow — Validation des sources et volumétrie

**J1 · M1 · [Issue #7](https://github.com/khadija-ait18/bikeflow/issues/7) · Version proposée à la revue**

## Décision proposée

Les trois sources permettent de poursuivre le prototype. Les 2 124 475 trajets de janvier 2025 permettent de tester le traitement par lots. Pour le rejeu, 1 922 528 trajets ont deux codes associés à des fiches GBFS uniques. La validation géographique et la confirmation du fuseau des trajets restent nécessaires avant d’utiliser cette sélection pour une évaluation.

## Disponibilité des stations Citi Bike

Le 21 décembre 2026 à 13 h 16 UTC, le script `ingestion/collecter_gbfs.py` a interrogé le [catalogue GBFS](https://gbfs.citibikenyc.com/gbfs/gbfs.json) et enregistré les deux réponses JSON dans le dossier local `data/raw/20261221T131655_554825Z/`. Les tailles ci-dessous correspondent aux fichiers enregistrés sur disque.

| Flux | Lignes dans data.stations | Identifiants distincts | Octets | TTL annoncé |
|---|---:|---:|---:|---:|
| [station_information](https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_information.json) | 2 521 | 2 521 | 1 364 451 | 60 s |
| [station_status](https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_status.json) | 2 521 | 2 521 | 970 544 | 60 s |

Les fiches décrivent les stations (`station_id` en texte, `name`, coordonnées `lat` et `lon`, capacité entière). Les états contiennent les compteurs de vélos et de places disponibles ou indisponibles, les indicateurs de service codés 0 ou 1 et l’heure de dernière observation `last_reported` en secondes Unix.

### Qualité et conséquences pour le traitement

Pour reproduire le contrôle depuis la racine du projet avec Pandas installé, exécuter `python ingestion/analyser_gbfs.py data/raw/20261221T131655_554825Z` sur la collecte locale. Sans argument, le script sélectionne le dernier dossier horodaté contenant les deux JSON.

Les six champs contrôlés (capacité, vélos disponibles, places libres et trois indicateurs de service) ne présentent aucune valeur manquante sur les stations communes. Une capacité renseignée à zéro reste distincte d’une valeur manquante.

Une jointure externe Pandas sur `station_id` avec vérification de l’unicité des deux côtés donne 2 521 correspondances et aucun identifiant orphelin. Ce contrôle porte sur les deux flux GBFS. La section historique présente le rapprochement distinct entre CSV et GBFS.

- Sur 947 stations sans vélo disponible, 262 sont installées et ouvertes à la location. Sur 165 stations sans place disponible, 90 sont installées et ouvertes aux retours. Vérifier ces conditions avant de déclencher les alertes.
- 24 fiches indiquent une capacité de zéro. Les 24 stations ont la location désactivée. Le contrat Kafka v1 exige une capacité positive. Conserver les données brutes, signaler ces fiches et les isoler avant publication. Éviter tout calcul de taux d’occupation avec un dénominateur nul.

Après application du critère de capacité entière positive, 2 497 stations sur 2 521 (99,05 %) restent dans l’analyse. Le retrait des 24 stations ne change aucun des deux décomptes sur cet instantané (262 stations vides ouvertes à la location et 90 pleines ouvertes aux retours). Ce contrôle concerne uniquement la capacité, avant validation complète du message Kafka.

### Estimation du stockage quotidien

Pour une fiche réseau complète par jour et un instantané des états par minute, à taille constante, le stockage brut estimé est de **1 398 947 811 octets par jour**, soit **1,40 Go** (base décimale). Calcul effectué avec 1 364 451 + 1 440 × 970 544. Cette hypothèse exclut la météo, les archives, les journaux et Kafka.

### Fréquence observée le 21 décembre 2026

Le script `python ingestion/frequence_gbfs.py` a effectué trois relevés de chaque flux entre 14 h 58 min 51 s et 15 h 01 min 05 s UTC. Les deux flux annoncent un TTL de 60 s. Avec le temps de téléchargement, les relevés successifs d’un même flux sont espacés de 65 puis 67 secondes. Les six réponses contiennent chacune 2 521 stations. Trace locale dans `data/raw/frequence_20261221T145849_201751Z.csv`.

| Flux | Relevés | Écart de last_updated | Stations dont la ligne diffère |
|---|---|---:|---:|
| station_information | 1 → 2 | 60 s | 2 |
| station_information | 2 → 3 | 60 s | 0 |
| station_status | 1 → 2 | 120 s | 2 429 |
| station_status | 2 → 3 | 60 s | 1 749 |

Le TTL indique la durée de cache annoncée. Les écarts de publication observés ne garantissent pas une périodicité fixe. Un relevé intermédiaire peut avoir échappé à la collecte. La comparaison porte sur la ligne complète par identifiant, y compris `last_reported`. Un changement ne signifie donc pas nécessairement qu’un vélo a été déplacé. Pour le prototype, commencer par une interrogation des états toutes les 60 s et confirmer cette hypothèse sur une période plus longue.

### Deuxième mesure du 21 décembre 2026

Le fichier local `data/raw/frequence_20261221T151802_187083Z.csv` couvre 15 h 18 min 06 s à 15 h 20 min 21 s UTC. Chaque réponse contient 2 521 stations et annonce un TTL de 60 secondes.

| Flux | Écarts de collecte | Écarts de publication | Lignes modifiées par intervalle |
|---|---|---|---|
| station_information | 65 s puis 67 s | 120 s puis 60 s | 2 puis 2 |
| station_status | 66 s puis 67 s | 60 s puis 120 s | 1 759 puis 2 320 |

Sur les deux campagnes, on observe cinq écarts de 60 s et trois de 120 s. Ces écarts ne mesurent pas le retard des événements dans Spark. Pour évaluer le watermark proposé de cinq minutes, observer les heures des événements en retard par rapport au maximum déjà vu dans le flux.

## Open-Meteo — New York

Le 22 décembre 2026 à 14 h 15 UTC, `python ingestion/explorer_meteo.py` a testé deux requêtes sans clé pour le point 40,7128° N, 74,0060° O. Les réponses JSON et le bilan avec les URL exactes se trouvent localement dans `data/raw/meteo/20261222T141524_859404Z/`.

| API | Plage UTC incluse | Heures | Octets JSON |
|---|---|---:|---:|
| [Prévisions](https://open-meteo.com/en/docs) | 22 décembre 00 h au 23 décembre 2026 23 h | 48 | 1 658 |
| [Archives](https://open-meteo.com/en/docs/historical-weather-api) | 1er janvier 00 h au 31 janvier 2025 23 h | 744 | 21 710 |

Les tableaux horaires contiennent les dates UTC, la température à 2 m en °C et les précipitations en mm. Aucun trou, doublon horaire, relevé manquant ou cumul négatif détecté. La prévision couvre deux jours civils à partir de minuit UTC. Pour H+1, choisir l’heure cible et conserver la date de collecte pour éviter d’utiliser une prévision reçue après la décision.

Une requête de prévision par heure représente environ 39 792 octets par jour à taille constante. Total avec GBFS estimé à 1 398 987 603 octets par jour hors archives et métadonnées. Ce scénario mutualise un point météo pour tout le réseau. Le pas horaire des données ne mesure pas la fréquence de renouvellement du modèle.

Source météo à créditer : [Open-Meteo](https://open-meteo.com/). Les [conditions d’accès gratuit](https://open-meteo.com/en/terms) prévoient un usage non commercial avec moins de 600 appels par minute, 5 000 par heure et 10 000 par jour.

La collecte du 22 décembre à 14 h 27 UTC contient 48 heures de prévision (1 660 octets) et 744 heures historiques (21 711 octets). Les 792 horodatages et les deux séries de mesures sont identiques à ceux du premier test. La légère différence de taille ne révèle donc aucun changement météorologique. Deux observations à environ 12 minutes d’écart ne permettent pas de déterminer la cadence de renouvellement.

### Actualisation et couverture locale

Les quatre relevés du 22 décembre 2026 portent sur les mêmes 48 heures cibles. Les séries de 14 h 15, 14 h 26 et 14 h 27 UTC sont identiques. À 14 h 55 UTC, 16 températures diffèrent de celles de 14 h 27 et aucune précipitation ne change. Les relevés montrent au moins une révision entre ces deux appels. Leur espacement de 28 minutes ne suffit pas à établir une période de mise à jour. La [documentation des modèles](https://open-meteo.com/en/docs) indique des cadences variables selon le modèle. Le test utilise la sélection automatique et un point unique pour tout le réseau.

Si les horaires des trajets sont en heure de New York, janvier local couvre le 1er janvier à 05 h UTC jusqu’au 1er février à 05 h UTC exclu. La requête initiale de janvier UTC omettait donc les cinq dernières heures locales. Le test avec `--mois-local` du 22 décembre à 14 h 55 UTC a récupéré 768 heures sur deux dates limites incluses (22 388 octets), puis sélectionné 744 heures distinctes pour le mois local. Utiliser la colonne `time_utc` du fichier `janvier_new_york.csv` après conversion des trajets en UTC. Cette sélection couvre les départs du mois. Pour les arrivées du mois suivant, étendre la fenêtre si nécessaire.

## Historique Citi Bike — janvier 2025

Le 22 décembre 2026, téléchargement de [l’archive mensuelle](https://s3.amazonaws.com/tripdata/202501-citibike-tripdata.zip) de 414 213 312 octets. Contrôle CRC réussi. Empreinte SHA-256 locale : `ed3b0138903960afe50386ab44fec8bf52d69474b26f5c0af83e648094aea096`.

| Fichier | Octets CSV | Enregistrements hors en-tête |
|---|---:|---:|
| 202501-citibike-tripdata_1.csv | 195 009 639 | 1 000 000 |
| 202501-citibike-tripdata_2.csv | 194 993 655 | 1 000 000 |
| 202501-citibike-tripdata_3.csv | 24 209 588 | 124 475 |
| Total | 414 212 882 | 2 124 475 |

Les trois fichiers ont les mêmes 13 colonnes. Conserver les identifiants en texte (`ride_id`, `start_station_id`, `end_station_id`), convertir les horaires (`started_at`, `ended_at`) après confirmation du fuseau et les coordonnées en décimaux (`start_lat`, `start_lng`, `end_lat`, `end_lng`). Les autres champs sont textuels (`rideable_type`, `start_station_name`, `end_station_name`, `member_casual`).

### Contrôles pour la jointure M1–M2

Le décompte porte sur les enregistrements CSV avant dédoublonnage par `ride_id`. Aucune ligne rejetée pour nombre de colonnes incorrect ou en-tête répété. Il manque 564 identifiants de départ et 4 322 identifiants de retour. Les deux identifiants manquent sur 92 lignes.

Sur 2 277 codes de station distincts non vides, aucun ne correspond directement à `station_id` dans les fiches GBFS du 21 décembre 2026. En revanche, 2 112 codes correspondent chacun à un seul `short_name` (92,75 %), soit 2 027 654 départs et 2 012 849 retours associés séparément. Les 165 autres codes restent à examiner. Les stations peuvent avoir changé entre les deux périodes.

Construire une table de correspondance de `short_name` vers `station_id`, contrôler les noms et les coordonnées avant validation, puis isoler les cas non résolus. Ne pas remplacer la clé Kafka par le code historique.

### Qualité des 13 colonnes et couverture par trajet

Le profilage par lots de 100 000 lignes conserve les identifiants en texte. Le contrôle d’unicité couvre les trois fichiers ensemble. Aucun trajet n’a été supprimé.

| Champs | Contrôle sur les 2 124 475 lignes |
|---|---|
| `ride_id` | 2 124 475 valeurs distinctes, aucune valeur vide |
| `started_at`, `ended_at` | Toutes les dates sont lisibles et les durées strictement positives |
| `rideable_type` | 1 493 551 vélos électriques et 630 924 classiques |
| `member_casual` | 1 922 616 trajets d’abonnés et 201 859 trajets occasionnels |
| `start_station_id`, `start_station_name`, `start_lat`, `start_lng` | 564 valeurs vides dans chacune des quatre colonnes |
| `end_station_id`, `end_station_name`, `end_lat`, `end_lng` | Respectivement 4 322, 3 975, 4 310 et 4 310 valeurs vides |

Aucune coordonnée renseignée ne dépasse les bornes géographiques de latitude et longitude. Ce test ne vérifie pas la position exacte de la station.

| Couverture des deux extrémités via short_name | Trajets |
|---|---:|
| Deux codes associés chacun à une seule fiche GBFS | 1 922 528 |
| Deux codes présents, dont au moins un sans correspondance unique | 197 153 |
| Au moins un code absent (564 + 4 322 − 92 absents aux deux extrémités) | 4 794 |

La couverture des trajets complets atteint **90,49 %** avant vérification des noms et coordonnées. Pour le rejeu, conserver ces candidats et documenter les exclusions. Pour les agrégats horaires, M2 peut exploiter séparément chaque départ ou retour valide, même si l’autre extrémité est inconnue.

## Reproduction

Depuis la racine du projet, exécuter les commandes suivantes avec Python. L'analyse lit le ZIP directement et utilise la dernière fiche GBFS disponible. Une autre date de référence peut modifier les correspondances.

```powershell
python ingestion/collecter_gbfs.py
python ingestion/analyser_gbfs.py
python ingestion/frequence_gbfs.py
python ingestion/explorer_meteo.py --mois-local
python ingestion/telecharger_historique.py
python ingestion/analyser_historique.py
python ingestion/qualite_historique.py
```

Conserver le ZIP et les bilans JSON dans `data/raw/citibike/` hors du dépôt public, conformément aux précautions de diffusion de [l’inventaire des sources](sources.md).

## Limites et mesures prévues

| Source | Limite observée ou documentée | Conséquence pour BikeFlow |
|---|---|---|
| GBFS | Accès testé sans clé. Aucun quota chiffré identifié sur la [page des données](https://citibikenyc.com/system-data). Mesures courtes sur un seul jour. | Respecter le TTL, ralentir en cas de limitation, journaliser les pannes et préparer le rejeu. Prolonger les mesures avant de dimensionner le streaming. |
| Trajets mensuels | [Citi Bike](https://citibikenyc.com/system-data) filtre notamment les trajets du personnel de maintenance et les trajets de moins d’une minute. La [politique de partage](https://citibikenyc.com/data-sharing-policy) encadre leur redistribution. | Les trajets réalisés ne décrivent ni la demande insatisfaite ni les stocks exacts. Documenter les hypothèses de simulation et conserver les données brutes hors GitHub. |
| Météo | La météo historique reconstituée peut différer des prévisions connues au moment de la décision. | Distinguer analyse rétrospective et évaluation prédictive. Conserver l’heure de collecte et ne retenir que les prévisions disponibles à la décision. |

M2 vérifiera avec M1 les coordonnées et les noms des stations associées et le fuseau des CSV. Les tests J1 portent sur les sources et leur volume. La publication Kafka et l’évaluation du rejeu relèvent des jalons suivants.
