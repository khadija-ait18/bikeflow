# Validation empirique des règles d'alertes — BikeFlow

**Responsable :** Marwa Azhor (M4)  
**Jalon :** J1 — Validation des règles métier  
**Date :** 21/12/2026

## 1. Objectif

Vérifier la pertinence des indicateurs `is_installed`, `is_renting` et `is_returning` dans la détection des ruptures de disponibilité des stations Citi Bike.

L'objectif est de déterminer si une station vide ou pleine conserve ses autorisations de location et de retour, indépendamment de la disponibilité effective des vélos et des emplacements.

## 2. Source de données

- Source : API GBFS Citi Bike.
- Endpoint : https://gbfs.citibikenyc.com/gbfs/en/station_status.json
- Date de l'instantané : 2026-12-21T15:52:07Z.
- Nombre total de stations recensées : 2 521.
- Outil utilisé : PowerShell (`Invoke-RestMethod`).

## 3. Méthodologie

1. Récupérer les états des stations depuis l'API.
2. Sélectionner les stations installées (`is_installed = 1`).
3. Identifier les stations sans vélo disponible.
4. Identifier les stations sans emplacement disponible.
5. Regrouper les résultats selon les indicateurs `is_renting` et `is_returning`.
6. Comparer les alertes obtenues avec et sans filtrage des services.

## 4. Résultats expérimentaux

| Situation      | is_renting | is_returning | Nombre |
| -------------- | ---------: | -----------: | -----: |
| Station vide   |          0 |            0 |     52 |
| Station vide   |          1 |            1 |    349 |
| Station pleine |          0 |            0 |      8 |
| Station pleine |          1 |            1 |    169 |

Parmi les 401 stations installées et vides, 87,03 % conservent leur autorisation de location.

Parmi les 177 stations installées et pleines, 95,48 % conservent leur autorisation de retour.

## 5. Comparaison des règles d'alertes

| Type d'alerte | Sans filtrage des services | Avec filtrage |
| ------------- | -------------------------: | ------------: |
| EMPTY         |                        401 |           349 |
| FULL          |                        177 |           169 |
| Total         |                        578 |           518 |

L'utilisation des indicateurs de service permet d'exclure 60 alertes, soit une réduction de 10,38 % du nombre d'alertes sur l'instantané étudié.

## 6. Règles métier retenues

### Alertes critiques

- EMPTY : station installée, location autorisée et zéro vélo disponible.
- FULL : station installée, retour autorisé et zéro emplacement disponible.

### Alertes préventives

- LOW_BIKES : station installée, location autorisée et disponibilité des vélos strictement positive et inférieure ou égale à 20 % de la capacité.
- LOW_DOCKS : station installée, retour autorisé et disponibilité des emplacements strictement positive et inférieure ou égale à 20 % de la capacité.

Le seuil préventif de 20 % constitue un choix métier configurable qui devra être évalué sur les données réelles.

## 7. Limites de l'expérience

L'analyse repose sur un seul instantané de l'API. Elle ne permet pas de déterminer les causes de désactivation des services ni leur évolution temporelle.

Les situations dans lesquelles un seul service est autorisé n'ont pas été observées parmi les stations vides ou pleines étudiées. Elles restent néanmoins prises en charge conformément au contrat M1–M4.

Cette expérience ne valide pas encore le seuil préventif de 20 %.

## 8. Conclusion

Les résultats confirment que l'autorisation d'un service ne dépend pas systématiquement de la disponibilité des vélos ou des emplacements.

L'intégration des indicateurs de fonctionnement dans les règles d'alertes permet de distinguer les ruptures de disponibilité des situations de désactivation des services.

Les règles critiques définies dans le contrat `station.status.v1` sont donc conservées.
