# BikeFlow — Problématique métier et métriques d’évaluation

**Responsable :** M3 — Latifa Bahmane  
**Jalon :** J0 — Semaine 1  
**Périmètre :** prévision des départs et retours par station à H+1, puis évaluation d’un rééquilibrage simulé.

## 1. Problématique métier

Dans un service de vélos en libre-service, une station peut manquer de vélos au moment où un usager veut partir, ou de places au moment où il veut rendre son vélo. Ces déséquilibres réduisent la disponibilité du service. Les équipes d’exploitation peuvent déplacer des vélos, mais une tournée coûte du temps et des kilomètres. Elles ont donc besoin d’anticiper où et quand intervenir.

BikeFlow étudie une chaîne en deux étapes : estimer les départs et les retours attendus dans l’heure suivante pour chaque station, puis proposer des transferts de vélos qui limitent les stations vides ou pleines, sous des contraintes logistiques explicites.

## 2. Question de recherche

**Une prévision des départs et des retours par station à H+1, suivie d’un rééquilibrage glouton, peut-elle réduire le nombre de stations vides ou pleines et les demandes estimées non servies, sans entraîner un coût de déplacement disproportionné, par rapport à un scénario sans rééquilibrage ?**

Cette question comporte deux évaluations distinctes :

1. La qualité des prévisions, comparée à une référence simple.
2. L’effet opérationnel du plan de rééquilibrage, comparé à l’absence d’intervention dans le même scénario de demande.

Une meilleure MAE ne garantit pas, à elle seule, une meilleure tournée. Les résultats des deux évaluations seront présentés séparément.

## 3. Objectif et unité de prévision

Pour chaque station et chaque heure cible, prédire deux comptes non négatifs :

- **Départs :** nombre de trajets dont le départ a lieu à cette station pendant l’heure cible.
- **Retours :** nombre de trajets dont l’arrivée a lieu à cette station pendant l’heure cible.

L’horizon retenu est **H+1** : à l’heure de décision *t*, la cible couvre l’intervalle `[t, t + 1 h[`. Ainsi, à 10 h, elle couvre 10 h inclus à 11 h exclu. Les horodatages du contrat Gold sont en UTC ; `hour_local` fournit l’heure locale de New York. La convention exacte des bornes horaires et du fuseau sera fixée avec M2 lors de la préparation des données. Le contrat d’état station, décrit dans [le contrat station.status.v1](../contracts/station.status.v1.md), distingue l’heure d’observation de l’heure d’ingestion et sépare les sources live et replay.

## 4. Comparaison des modèles

| Élément | Définition proposée |
|---|---|
| Référence | Moyenne historique des départs ou retours pour la station et le même créneau hebdomadaire, calculée uniquement sur les données d’entraînement. Prévoir une règle de repli documentée pour les stations ou créneaux sans historique. |
| Modèle candidat | Modèle Gradient Boosting entraîné pour estimer les comptes de départs et de retours. L’encodage de l’identifiant de station et le choix d’une ou de deux régressions seront documentés avec l’implémentation. |
| Variables candidates | Créneau horaire et jour de semaine, historiques récents disponibles à l’heure de décision, et météo uniquement si la prévision météo était disponible à cette heure. |
| Mesure principale | MAE séparée pour les départs et les retours, en trajets par station et par heure. Rapporter aussi la MAE par station quand le volume d’observations le permet. |
| Comparaison | Évaluer la référence et le Gradient Boosting sur exactement les mêmes stations, heures et valeurs cibles. Rapporter les résultats agrégés et signaler les stations ou périodes pour lesquelles l’écart est important. |

La MAE est la moyenne de la valeur absolue de l’écart entre le compte observé et le compte prédit. Les départs et les retours sont deux cibles différentes : leurs scores ne seront pas fusionnés en une seule valeur.

## 5. Protocole de validation et prévention des fuites

- Séparer entraînement, validation et test dans l’ordre chronologique. Ne pas mélanger aléatoirement des heures futures avec des heures passées.
- Calculer les moyennes de référence et ajuster les transformations uniquement sur l’entraînement. Choisir les paramètres du modèle avec la validation ; réserver le test à l’évaluation finale.
- Pour une prévision à H+1, n’utiliser que les informations disponibles à l’heure de décision. En particulier, une observation météo historique de l’heure cible ne peut pas remplacer une prévision météo qui aurait réellement été disponible à l’avance.
- Aligner les trajets, les stations et la météo sur une même convention UTC avant de construire les comptes horaires.
- Répéter l’évaluation sur plusieurs fenêtres chronologiques si les données le permettent. La source historique et le mois de départ restent à confirmer avec M2 et M3, comme indiqué dans [docs/sources.md](sources.md).

Les trajets historiques décrivent les courses réalisées ; ils ne recensent pas les tentatives bloquées par une station vide ou pleine. Les stocks historiques reconstruits à partir de ces trajets sont donc des estimations et dépendent du stock initial, de la capacité retenue et de l’ordre de traitement des événements. Ces limites seront indiquées avec les résultats. Si un seul mois est disponible, l’évaluation sera présentée comme un premier test sur ce mois, sans conclure à une généralisation saisonnière.

## 6. Évaluation du rééquilibrage

À l’heure de décision, estimer l’état futur d’une station à partir du stock courant et des prévisions :

**stock projeté = stock courant + retours prévus − départs prévus**

Le stock utilisable doit respecter les bornes de zéro et de la capacité de la station. Un prototype glouton peut ensuite associer des stations excédentaires à des stations déficitaires. L’algorithme devra appliquer les mêmes paramètres et le même état initial dans les scénarios comparés.

| Métrique | Définition à rapporter |
|---|---|
| Stations vides | Nombre de stations opérationnelles dont le stock est nul à l’horizon évalué, avec location autorisée. |
| Stations pleines | Nombre de stations opérationnelles dont les places disponibles sont nulles à l’horizon évalué, avec retour autorisé. |
| Demandes estimées non servies | Indicateur de simulation fondé sur la demande estimée et le stock ou les places disponibles. Le nombre réel de demandes refusées n’est pas observable dans les trajets réalisés ; préciser la règle de calcul et la qualifier de proxy. |
| Vélos déplacés | Nombre total de vélos transférés par le plan. Compter chaque vélo transféré une seule fois, et non une fois à l’origine puis une seconde fois à destination. |
| Distance estimée | Somme des distances entre les arrêts consécutifs de la tournée. Si le prototype utilise une distance géographique directe, l’indiquer comme une borne approximative et non comme une distance routière. |

Comparer au minimum :

1. **Sans rééquilibrage** : le stock initial évolue sous le scénario de demande retenu, sans transfert.
2. **Avec rééquilibrage** : le même stock initial et le même scénario de demande, avec le plan glouton.

Présenter pour chaque scénario les métriques de service, le nombre de vélos déplacés et la distance estimée. Pour éviter une comparaison trompeuse, documenter les hypothèses de simulation et garder identiques les données, la période, les stations et les paramètres communs.

## 7. Hypothèses à confirmer avant les résultats finaux

Les points suivants restent à fixer avec l’équipe et les jalons d’ingestion et d’optimisation :

- le périmètre de stations et la règle d’inclusion des trajets incomplets ; le mois de référence pour J2 est novembre 2026 ;
- le fuseau et les bornes exactes de chaque heure cible ;
- la méthode de reconstruction des stocks, le stock initial et les capacités historiques ;
- la disponibilité de prévisions météo historiques au moment de décision ;
- la capacité du véhicule, le dépôt de départ, le budget de distance ou de temps et les règles de transfert ;
- la formule exacte du proxy de demandes non servies et l’ordre des mouvements dans le rejeu.

En attendant ces décisions, les choix d’implémentation seront paramétrables et les hypothèses utilisées seront consignées. Aucun gain du modèle ou de la tournée ne sera annoncé avant l’évaluation sur les données retenues.
