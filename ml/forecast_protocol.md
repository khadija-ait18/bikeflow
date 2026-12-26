# Spécification J1 — Prévision de la demande (M3)

**Responsable :** M3 — Data Science & optimisation  
**Statut :** protocole J1, horizon retenu après revue  
**Dépendance de données :** contrat publié `contracts/gold.hourly/schema.json` (PR #20 fusionnée). L’exemple de données est `contracts/samples/gold_hourly_sample.parquet`.

## 1. Question métier

À partir des informations disponibles au début d’une heure, prévoir, pour chaque station, les départs et retours pendant l’heure suivante. Ces prévisions serviront ensuite à repérer les stations susceptibles d’être vides ou pleines et à préparer des tournées de rééquilibrage.

## 2. Unité, horizon et cibles

Une observation correspond à une station et à une heure cible.

À l’heure de décision `t`, l’horizon H+1 retenu est l’intervalle `[t, t + 1 h[`. Par exemple, à 10 h, la prévision porte sur les événements de 10 h inclus à 11 h exclu.

Les cibles sont les valeurs de la ligne Gold dont `hour_start = t` :

- `departures` : nombre de trajets partis de la station pendant `[t, t + 1 h[` ;
- `arrivals` : nombre de trajets arrivés à la station pendant `[t, t + 1 h[`.

Les horodatages et `hour_start` sont en UTC. `hour_local` est l’heure de New York, avec son décalage UTC. La convention est identique dans le contrat Gold et dans `docs/problem_statement.md`.

## 3. Variables disponibles à la décision

Le modèle ne reçoit que des informations connues à l’heure `t`.

**Entrées autorisées**

- `station_id` : identifiant texte égal au `short_name` GBFS normalisé de `silver.trips`. Ce n’est pas l’identifiant de la source `station.status.v1`.
- Heure et jour de semaine dérivés de `hour_local`.
- Historiques décalés de la même station : `departures_lag_1h`, `departures_lag_24h`, `departures_lag_168h`, `arrivals_lag_1h`, `arrivals_lag_24h`, `arrivals_lag_168h`. Ces variables décrivent des heures antérieures à `t`.

**Cibles, à prédire et jamais utilisées comme entrées pour cette ligne**

- `departures` et `arrivals` de la ligne `hour_start = t`.

**Variables exclues**

- `temperature` et `precipitation` observées pendant l’heure cible : elles ne sont pas connues à `t`. Une prévision météo archivée pourrait être étudiée plus tard, mais aucune variable de prévision météo n’est fournie par le contrat actuel.
- Toute valeur calculée à partir des départs ou retours de l’heure cible ou d’heures futures.

Les noms et types sont ceux de `contracts/gold.hourly/schema.json`. Les lags nuls au début de l’historique restent manquants : ils ne sont jamais remplacés par zéro. Pour les modèles qui utilisent `lag_168h`, exclure de l’entraînement et de l’évaluation les lignes où ce lag est nul, et comparer les modèles et la baseline sur les mêmes lignes.

## 4. Baseline

La baseline est calculée uniquement à partir de la période d’entraînement. Pour chaque station, elle prend la moyenne des valeurs des mêmes créneaux de jour de semaine et d’heure locale observés dans l’entraînement avant la période évaluée.

Il faut au moins 3 observations historiques pour utiliser cette moyenne par station-créneau. En dessous de ce seuil, utiliser la moyenne du même créneau sur l’ensemble des stations de l’entraînement ; si elle a elle aussi moins de 3 observations, utiliser la moyenne globale de la cible dans l’entraînement. Aucune observation de validation ou de test ne sert à construire la baseline.

## 5. Protocole d’évaluation

Le mois de référence pour J2 est **novembre 2026**. Le profilage disponible couvre 721 heures, 2 443 stations et environ 1,76 million de lignes.

Découpage chronologique proposé :

- entraînement : du 1er au 20 novembre 2026 inclus ;
- validation : du 21 au 25 novembre inclus ;
- test : du 26 au 30 novembre inclus.

Ces coupures doivent être appliquées à `hour_start` en UTC, sans mélanger aléatoirement les heures. Les lignes dont un lag requis est nul sont exclues de la comparaison correspondante, jamais remplies par zéro.

Pour chaque cible, calculer la MAE globale :
`MAE = (1 / N) × somme(|valeur observée − valeur prédite|)`.
L’unité est le nombre de trajets par station-heure. Rapporter une MAE globale par cible (`departures`, puis `arrivals`) et, si le volume le permet, les MAE par station. Comparer la baseline et les modèles sur les mêmes lignes de test.

## 6. Limites et périmètre

Les trajets réalisés ne mesurent pas toute la demande qui n’a pas pu être satisfaite faute de vélos ou de places. Les trajets de plus de 24 heures sont exclus de Gold. Les données disponibles sont des archives mensuelles : ce protocole ne démontre pas une prévision en direct.

La création des contrats de sortie `gold.predictions` et `gold.routes`, produits par M3 et consommés par M3/M4, est prévue au J2 dans la proposition M2 (PR #25). Leurs schémas seront coordonnés avec M2 et M4 ; ils ne sont pas nécessaires pour valider cette contribution M3 à J1.

## 7. Critères de fin pour la contribution M3 à J1

- La question métier, l’unité et l’horizon H+1 sont documentés et harmonisés avec J0.
- Les cibles sont séparées des entrées et des variables exclues.
- La baseline, le seuil d’historique et la règle de repli sont définis sans fuite de données.
- Le découpage chronologique et la MAE sont définis.
- Le contrat `gold.hourly`, les limites des données et les travaux hors J1 sont identifiés.

J1 définit le protocole ; il ne comprend pas l’entraînement d’un modèle. L’application de la baseline et l’évaluation sur novembre 2026 sont prévues en J2.
