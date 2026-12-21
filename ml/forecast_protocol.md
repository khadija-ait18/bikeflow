# Spécification J1 — Prévision de la demande (M3)

**Responsable :** M3 — Data Science & optimisation  
**Statut :** proposition de protocole J1, à valider avec l’équipe  
**Dépendance de données :** contrat `gold.hourly`, produit par M2. M3 peut avancer avec un petit jeu fictif conforme au contrat.

## 1. Question métier

À partir des informations disponibles au début d’une heure, peut-on prévoir, pour chaque station, le nombre de départs et de retours pendant l’heure suivante ? Ces prévisions serviront ensuite à repérer les stations susceptibles d’être vides ou pleines et à préparer des tournées de rééquilibrage.

## 2. Unité et cibles

Une observation correspond à une station et une heure de prévision.

Pour une heure de décision `t`, les cibles sont les comptes observés dans l’intervalle `[t, t + 1 heure)` :

- `target_departures` : nombre de trajets dont le départ de cette station a lieu dans l’intervalle ;
- `target_arrivals` : nombre de trajets dont l’arrivée à cette station a lieu dans l’intervalle.

Les horodatages échangés et stockés restent en UTC. Les variables calendaires locales, si elles sont utilisées, sont dérivées explicitement dans le fuseau `America/New_York`.

## 3. Données d’entrée attendues

Le modèle consommera la table horaire `gold.hourly` définie par M2. Le schéma attendu au niveau métier est :

- `station_id` : identifiant stable de la station ;
- `hour_start` : début de l’heure en UTC ;
- `departures`, `arrivals` : comptes observés pour cette heure ;
- `temperature`, `precipitation` : météo disponible ;
- variables historiques décalées, calculées sans regarder le futur.

Les noms finaux et les types doivent suivre le contrat versionné `contracts/gold.hourly/` dès qu’il sera publié. Il ne faut pas créer une deuxième définition concurrente du schéma.

## 4. Baseline proposée

Avant tout modèle ML, utiliser une moyenne historique simple : pour chaque station, calculer la moyenne des départs et des retours observés aux précédents créneaux ayant le même jour de semaine et la même heure locale. Chaque valeur utilisée doit être antérieure à l’heure de prévision.

Si l’historique d’une station est insuffisant, appliquer une règle de repli déterministe : moyenne du même créneau pour l’ensemble des stations, calculée uniquement sur les observations antérieures. La baseline et les modèles seront comparés sur exactement les mêmes heures de test.

## 5. Protocole d’évaluation

1. Trier les observations par temps et découper en périodes consécutives : passé pour l’entraînement, période suivante pour la validation, période la plus récente pour le test.
2. Ne jamais mélanger aléatoirement les heures entre ces ensembles. Noter les dates de coupure réellement disponibles dans le rapport une fois le mois de données confirmé.
3. Calculer les features d’une prédiction uniquement à partir des informations connues à l’heure de décision. Ne pas utiliser une météo observée après cette heure ; utiliser une prévision météo archivée si elle est disponible, sinon exclure cette variable du test concerné.
4. Mesurer la MAE séparément pour les départs et les retours. Rapporter une MAE globale et, lorsque l’historique le permet, une MAE par station.
5. Comparer les modèles à la baseline sur les mêmes périodes et signaler les stations ou périodes où l’erreur reste élevée.

## 6. Limites à signaler

Les trajets historiques décrivent les trajets effectués, pas toute la demande qui n’a pas pu être satisfaite faute de vélos ou de places. Les cibles mesurent donc les départs et retours observés, et ne doivent pas être présentées comme une mesure complète de la demande latente.

## 7. Critères de fin pour la contribution M3 à J1

- La question métier et l’horizon H+1 sont documentés.
- Les deux cibles et leur grain station-heure sont définis.
- La baseline et sa règle de repli sont décrites sans fuite de données futures.
- Le découpage chronologique et la MAE sont définis.
- La dépendance au contrat `gold.hourly` de M2 et les limites des données sont explicites.

J1 ne comprend pas encore l’entraînement d’un modèle ML. La baseline sera appliquée à un échantillon en J2 ; la comparaison avec un modèle plus avancé viendra ensuite.
