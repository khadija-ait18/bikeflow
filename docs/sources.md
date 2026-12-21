# BikeFlow — Inventaire des sources de données

**J0 · Semaine 1 · M1 — Khaoula El Kadiri · [Issue #3](https://github.com/khadija-ait18/bikeflow/issues/3)**

BikeFlow suit la disponibilité des vélos à New York, prévoit les départs et les retours à une heure et prépare des tournées de rééquilibrage. Trois sources externes alimentent le projet. Un simulateur interne permettra de reproduire un scénario lorsque le flux en direct est indisponible.

| Source | Format et fréquence | Usage | État au J0 |
|---|---|---|---|
| Citi Bike GBFS | JSON par requête HTTP | Suivi des stations et alertes | Accès testé |
| Citi Bike System Data | Archive ZIP mensuelle contenant un ou plusieurs CSV | Entraînement et rejeu | Archive identifiée |
| Open-Meteo | JSON, valeurs horaires | Météo historique et prévisions | Requêtes préparées |
| Simulateur Python | Messages JSON dans Kafka, débit réglable | Tests reproductibles et démonstration | Conception proposée |

## 1. État des stations en direct

Le [catalogue GBFS de Citi Bike](https://gbfs.citibikenyc.com/gbfs/gbfs.json) fournit les URL dans `data.en.feeds`. Le producteur recherchera les flux par nom afin de suivre les changements d’adresse. Les deux réponses contiennent une liste `data.stations`.

| Flux identifié | Champs utilisés |
|---|---|
| [station_information](https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_information.json) | `station_id`, `name`, `lat`, `lon`, `capacity` |
| [station_status](https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_status.json) | `station_id`, `last_reported`, `num_bikes_available`, `num_docks_available`, `num_bikes_disabled`, `num_docks_disabled`, `is_installed`, `is_renting`, `is_returning` |

Conserver `station_id` en texte pour relier les deux flux. Utiliser `last_reported` comme heure d’observation en UTC. Avant de signaler une station vide ou pleine, vérifier son installation et l’ouverture du service concerné (location ou retour).

**Premier contrôle.** Le 21 décembre 2026 à 13 h 16 UTC, la collecte sans clé a donné 2 521 fiches et 2 521 états, sans doublon ni identifiant orphelin. Ce résultat porte sur un seul instantané. Au J1, mesurer la fraîcheur et la fréquence de mise à jour, examiner le champ `ttl` et vérifier les limites de requêtes avant de programmer une collecte périodique.

## 2. Trajets historiques de Citi Bike

La [description des trajets](https://citibikenyc.com/system-data) renvoie au [répertoire officiel des archives](https://s3.amazonaws.com/tripdata/index.html). Pour un premier essai sur New York, le mois proposé est janvier 2025, fichier [202501-citibike-tripdata.zip](https://s3.amazonaws.com/tripdata/202501-citibike-tripdata.zip). Le mois reste à confirmer avec M2 et M3.

Chaque trajet fournit notamment un identifiant, des heures de départ et d’arrivée et les identifiants des stations de départ et d’arrivée. Lire tous les CSV de l’archive pour couvrir le mois. Vérifier les en-têtes, les valeurs manquantes, le fuseau horaire et la correspondance des identifiants avec GBFS avant de joindre les sources.

**Accès et diffusion.** Prévoir de l’espace pour l’archive et son extraction. Conserver les données brutes hors du dépôt public et partager les instructions de téléchargement. La [politique de Citi Bike](https://citibikenyc.com/data-sharing-policy) encadre notamment la redistribution des données comme jeu autonome.

## 3. Météo horaire

Les exemples utilisent un point de référence à New York (40,7128° N, 74,0060° O). Les paramètres demandent la température à deux mètres (`temperature_2m`, °C) et les précipitations (`precipitation`, mm) en UTC.

| Usage | Documentation | Exemple de requête JSON |
|---|---|---|
| Enrichir les trajets passés | [Archives Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api) | [Janvier 2025](https://archive-api.open-meteo.com/v1/archive?latitude=40.7128&longitude=-74.0060&start_date=2025-01-01&end_date=2025-01-31&hourly=temperature_2m,precipitation&timezone=UTC) |
| Prévoir la demande à H+1 | [Prévisions Open-Meteo](https://open-meteo.com/en/docs) | [Prévisions horaires](https://api.open-meteo.com/v1/forecast?latitude=40.7128&longitude=-74.0060&hourly=temperature_2m,precipitation&timezone=UTC) |

Associer les valeurs à leur heure dans `hourly.time`. Pour une prédiction, retenir uniquement les prévisions disponibles à l’heure de décision. Ajuster les bornes UTC après confirmation du fuseau des trajets.

**Accès.** L’[offre gratuite](https://open-meteo.com/en/pricing) prévoit un usage non commercial, sans garantie de disponibilité, avec une limite de 10 000 appels par jour. Mutualiser la requête météo pour les stations de la zone. Vérifier les quotas applicables et les conditions d’attribution au J1.

## 4. Rejeu prévu en cas de panne

1. Charger les trajets du mois retenu, associer les stations et fixer une capacité ainsi qu’un stock initial documenté pour chaque station simulée.
2. Créer un départ et un retour par trajet exploitable. Trier les événements par heure UTC avec un ordre stable en cas d’égalité.
3. Retirer un vélo au départ et en ajouter un au retour. Journaliser les mouvements impossibles sans produire de stock négatif ni dépasser la capacité.
4. Publier les états simulés à vitesse réglable sur `station.status.v1`, avec `station_id` comme clé Kafka, `source=replay` et un `event_id` stable lors des relances. Distinguer l’heure simulée de l’heure d’ingestion.
5. Séparer les états par couple (`source`, `station_id`) pour préserver le dernier état réel. Les stocks reconstruits sont des estimations, car les fichiers décrivent les trajets effectués.

## Suite au J1

Tester les requêtes météo, télécharger le mois retenu, mesurer les volumes et le nombre de lignes, vérifier la couverture des stations et consigner les conditions d’accès et de réutilisation. Le développement du simulateur et le test de publication Kafka sont prévus au J3.
