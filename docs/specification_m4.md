# BikeFlow — Spécification M4 : streaming, alertes et tableau de bord

**Jalon J1 — Issue #8 — Responsable : Marwa Azhor (M4)**  
**J1.** Contribution validée par M4. Les interfaces avec M2 et M3 restent à confirmer en équipe.

## 1. Objectif et périmètre

Surveiller l'état des stations Citi Bike, détecter les ruptures et les faibles disponibilités, conserver des résultats fiables dans MongoDB et présenter à l'opérateur les états, les alertes, les prévisions H+1 et les tournées de rééquilibrage. M4 consomme les événements de M1 et les résultats de M3 ; M2 fournit l'environnement commun et les interfaces lakehouse nécessaires. Le calcul des prévisions et l'optimisation des tournées restent du ressort de M3.

## 2. Interface d'entrée

Respecter le [contrat station.status.v1](../contracts/station.status.v1.md) : topic `station.status.v1`, clé Kafka `station_id`, objet JSON UTF-8, 14 champs obligatoires, `schema_version = 1`, horodatages UTC, source `live` ou `replay`. Le fichier [de test](../contracts/station.status.v1.test.jsonl) constitue la base des tests de réception.

## 3. Exigences fonctionnelles

| ID | Exigence | Justification |
|---|---|---|
| EF01 | Consommer Kafka avec Spark Structured Streaming. | Découpler collecte et traitement. |
| EF02 | Contrôler JSON, présence et type des 14 champs, identifiants non vides, dates UTC valides, compteurs entiers non négatifs, capacité strictement positive, source et version autorisées. Isoler les rejets avec leur motif. | Éviter les faux états et les fausses alertes. |
| EF03 | Calculer séparément les ratios vélos disponibles / capacité et places disponibles / capacité ; conserver les compteurs indisponibles. | Les places disponibles ne sont pas nécessairement le complément des vélos disponibles. |
| EF04 | Détecter les ruptures et faibles disponibilités selon les règles ci-dessous. | Prioriser les interventions. |
| EF05 | Conserver les états fermés et non installés, sans alerte de rupture pour les services non autorisés. | Distinguer maintenance et besoin de rééquilibrage. |
| EF06 | Gérer les épisodes d'alerte : ouverture, actualisation, changement de gravité et résolution. | Éviter une nouvelle alerte à chaque observation identique et mesurer la durée de rupture. |
| EF07 | Dédupliquer par `event_id` et assurer l'idempotence des écritures, y compris après reprise. | Éviter les effets multiples des renvois. |
| EF08 | Conserver le dernier état par `(source, station_id)` selon `event_time`. Une observation plus ancienne ne modifie ni l'état courant ni ses alertes opérationnelles. | Résister aux arrivées désordonnées. |
| EF09 | Afficher la fraîcheur des observations et signaler les données obsolètes. | Ne pas présenter un ancien état comme actuel. |
| EF10 | Isoler les modes direct et rejeu, leurs états, alertes et horloges. | Éviter toute confusion entre simulation et réalité. |
| EF11 | Persister états, alertes et rejets dans MongoDB. | Servir les consultations et assurer la traçabilité. |
| EF12 | Présenter une carte, les KPI, les alertes, les prévisions H+1 et les tournées dans Streamlit, avec filtres. | Aider la décision logistique. |

### 3.1 Règles d'alerte

Toute alerte suppose `is_installed = true`. Le service concerné doit être autorisé.

| Code | Condition complémentaire | Gravité |
|---|---|---|
| EMPTY | `is_renting` et `bikes_available == 0` | Critique |
| FULL | `is_returning` et `docks_available == 0` | Critique |
| LOW_BIKES | `is_renting` et `0 < bikes_available / capacity <= 0.20` | Préventive |
| LOW_DOCKS | `is_returning` et `0 < docks_available / capacity <= 0.20` | Préventive |

Le seuil relatif de 20 % est configurable : il tient compte de la taille des stations et correspond à la proposition du cahier des charges. Ce n'est pas une norme GBFS ni une prédiction H+1. Les alertes critiques sont affichées en premier. Les deux familles (vélos et places) sont indépendantes ; une station peut présenter deux alertes simultanées.

### 3.2 Cycle de vie

Un épisode actif est identifié par la source, la station et la famille (vélos ou places). Une observation plus récente confirmant la même situation actualise l'épisode sans en créer un autre. Un changement de gravité met à jour l'épisode ; un retour au-dessus du seuil ou une désactivation du service le clôture avec un motif distinct. Une donnée obsolète ne prouve pas la résolution : afficher la dernière situation connue avec un indicateur de fraîcheur. Un nouvel épisode est créé lors d'une nouvelle dégradation après clôture.

### 3.3 Temps et fraîcheur

Pour le direct, l'âge est calculé depuis `event_time` : actualisé jusqu'à 2 minutes incluses, retardé au-delà de 2 et jusqu'à 5 minutes, obsolète au-delà de 5 minutes. Ces seuils sont motivés par la collecte prévue chaque minute et les intervalles de publication observés de 60 à 120 secondes. En rejeu, utiliser l'horloge simulée. Mesurer séparément la latence technique.

Une watermark initiale de 10 minutes est proposée si une opération Spark avec état en nécessite une ; elle borne l'état de déduplication, sans remplacer le contrôle de l'ordre des observations dans MongoDB. Les horloges live et replay doivent être isolées avant toute opération avec watermark. Le traitement des observations de même `event_time` mais d'identifiants différents et la réinitialisation d'une session de rejeu restent à convenir avec M1.

## 4. Architecture et persistance

Kafka → parsing et validation Spark → séparation des sources → contrôle des doublons et de l'ordre temporel → calcul des indicateurs et alertes → MongoDB → Streamlit.

Écriture via `foreachBatch` et PyMongo dans l'environnement Docker commun. Utiliser des checkpoints persistants, des écritures conditionnelles et des clés déterministes. Une reprise de micro-batch doit pouvoir compléter une écriture partielle sans dupliquer les épisodes ni faire régresser les états ; tester explicitement ce cas. La stratégie détaillée de cohérence entre collections sera définie à l'implémentation, sans présumer de transactions multi-documents disponibles sur le MongoDB commun.

| Collection principale | Contenu / clé |
|---|---|
| `station_state` | Dernière observation, ratios, état opérationnel ; index unique `(source, station_id)` |
| `alerts` | Famille, gravité, statut, ouverture, actualisation, résolution et motif ; identifiant déterministe d'épisode basé sur l'événement d'ouverture et la famille ; unicité d'un épisode actif par source/station/famille |
| `rejected_events` | Motif, date, message ou extrait utile ; clé Kafka déterministe topic/partition/offset pour les rejets Kafka |

Les trois schémas et leurs tests ont été intégrés à `main` par la [PR #26](https://github.com/khadija-ait18/bikeflow/pull/26). Consulter le [répertoire commun des contrats](../contracts/README.md) pour les formats et le [cahier des charges](cahier_des_charges.md) pour les interfaces proposées. Un stockage technique complémentaire pourra être nécessaire pour la reprise et la déduplication durable.

## 5. Tableau de bord

- Supervision : stations surveillées, vélos et places disponibles, stations critiques, préventives, normales, fermées et obsolètes ; carte et filtres par station, gravité et source.
- Alertes : épisodes actifs classés par gravité, durée, dernière actualisation et historique des épisodes résolus.
- Prévisions : résultats H+1 de M3, avec heure de référence et horizon explicites.
- Tournées : ordre des interventions et quantités proposées par M3.

Les KPI comptent les stations distinctes (pas le nombre d'alertes), avec priorité critique sur préventive. Afficher explicitement les données obsolètes. Les coordonnées et noms de stations sont absents du contrat streaming : obtenir les métadonnées auprès de M1/M2 par `station_id`. Valider avec M3 les formats de prévisions et tournées ainsi que la correspondance des identifiants historiques.

## 6. Exigences non fonctionnelles et dimensionnement

| ID | Exigence / cible initiale |
|---|---|
| ENF01 | Latence P95 Kafka → persistance MongoDB inférieure à 30 s en charge nominale, à mesurer. |
| ENF02 | Déclenchement micro-batch toutes les 10 s, configurable. |
| ENF03 | Rafraîchissement Streamlit toutes les 15 s, configurable. |
| ENF04 | Aucun effet supplémentaire au renvoi d'un événement identique. |
| ENF05 | Reprise après panne par checkpoints et opérations idempotentes. |
| ENF06 | Support de la charge nominale, y compris une collecte groupée du réseau. |
| ENF07 | Seuils, délais, connexions et topic configurables. |
| ENF08 | Aucun secret ou archive brute dans Git ; accès MongoDB limité à l'environnement autorisé. |
| ENF09 | Logs et compteurs des événements traités, rejetés et erreurs. |
| ENF10 | Exécution reproductible avec Docker commun et instructions documentées. |
| ENF11 | Code modulaire, tests automatisés et documentation. |

Hypothèse de dimensionnement : 2 521 stations communes identifiées par M1, une observation par minute et par station, soit environ 42 événements/s en moyenne (3 630 240 événements/jour si toutes sont publiées systématiquement). La charge effective pourra être inférieure après exclusion des stations invalides. Tester aussi les rafales d'une collecte entière, puis 100 et 500 événements/s en rejeu. Ces valeurs sont des scénarios expérimentaux, non des performances acquises. La durée de conservation des alertes et rejets et les limites de stockage restent à définir avec M2 après mesure.

## 7. Critères de réception

| Test | Résultat attendu |
|---|---|
| T01 | Parsing des 14 champs et rejet des valeurs invalides. |
| T02–T03 | Détection EMPTY et FULL conformément au contrat. |
| T04 | Tests des seuils préventifs, notamment exactement 20 %, au-dessus et en dessous. |
| T05 | Aucune alerte sur un service fermé ou une station non installée. |
| T06 | Renvoi du même événement sans effet supplémentaire. |
| T07 | Un événement tardif ne fait pas régresser l'état courant. |
| T08 | Isolation d'un message sans capacité, sans arrêt du pipeline. |
| T09 | États et alertes indépendants entre live et replay. |
| T10 | Ouverture, aggravation, maintien, résolution et réouverture d'un épisode. |
| T11 | Fraîcheur correctement affichée aux limites de 2 et 5 minutes. |
| T12 | Redémarrage avec checkpoint et reprise après écriture partielle sans doublons. |
| T13 | Mesure de la latence P95 et du débit en charge nominale ; rapport des essais à 100 et 500 événements/s. |
| T14 | Affichage des états, alertes et filtres dans Streamlit. |
| T15 | Affichage des prévisions et tournées fournies par M3. |

Pour les 11 messages fictifs de M1, le résultat attendu est de 7 états distincts, 2 alertes critiques uniques et 1 rejet ; 1 doublon et 1 observation tardive sont identifiés. TEST-A reste vide en direct et possède un état indépendant à 12 vélos en simulation. Ces résultats sont attendus, non encore mesurés.

## 8. Validation J1 et points ouverts

Valider collectivement le seuil préventif, les délais, les interfaces M1/M2/M3, les identifiants en cas d'observations simultanées et les conventions de rejeu. J1 valide les spécifications ; les résultats d'implémentation et de tests seront produits aux jalons techniques suivants, notamment J4 pour les alertes MongoDB.

## Références techniques

- [Apache Spark 3.5.3 — Structured Streaming](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html)
- [MongoDB — Index uniques](https://www.mongodb.com/docs/manual/core/index-unique/)
- [MongoDB — Atomicité](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)
- [GBFS — Documentation](https://gbfs.org/)
