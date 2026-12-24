# BikeFlow — Cahier des charges

**J1 · [Issue #8](https://github.com/khadija-ait18/bikeflow/issues/8) · Version de travail à relire en équipe**  
Coordination M1 — Khaoula El Kadiri

## 1. Problème et périmètre

À New York, une station vide empêche un départ et une station pleine empêche un retour. BikeFlow doit aider l’opérateur à déterminer où intervenir dans l’heure à venir et combien de vélos déplacer. La démonstration proposée porte sur 50 à 100 stations et un camion simulé. Ce périmètre doit être validé après rapprochement de l’historique et des stations actuelles.

## 2. Questions métier et évaluation — M3

Quelles stations risquent de manquer de vélos ou de places à H+1 ? Une tournée fondée sur la prévision réduit-elle les ruptures à un coût de déplacement acceptable ?

Comparer les erreurs absolues moyennes des prévisions de départs et de retours à une référence simple sur une période ultérieure à l’entraînement. Comparer ensuite les scénarios avec et sans tournée sur les mêmes stocks et demandes. Mesurer les ruptures, les demandes simulées non servies et les kilomètres. Les trajets réalisés ne révèlent pas toute la demande non satisfaite.

**Horizon retenu.** À l’heure de décision `t`, prévoir pour chaque station les départs et les retours sur `[t, t + 1 h[`. À 10 h, on prévoit donc les mouvements de 10 h inclus à 11 h exclu. Un départ à 11 h appartient au créneau suivant.

Le [protocole M3 de la PR #17](https://github.com/khadija-ait18/bikeflow/pull/17) définit l’évaluation historique prévue au J2.

- **Données disponibles.** Les valeurs de `departures` et `arrivals` du créneau à prévoir sont les cibles. Utiliser la station, le calendrier local et les observations décalées de 1, 24 ou 168 heures. Exclure la météo observée pendant le créneau et toute information future. Écarter les lignes où une valeur décalée requise manque, sans la remplacer par zéro.
- **Découpage proposé pour novembre 2026.** Entraîner du 1er au 20, valider du 21 au 25 et tester du 26 au 30 inclus, sans mélange aléatoire. Appliquer les coupures à `hour_start` en UTC. Vérifier au J2 que les bornes couvrent les 721 heures du mois local de New York, y compris les dernières heures qui tombent le 1er décembre en UTC.
- **Prévision de référence.** Utiliser uniquement les données d’entraînement. Pour chaque cible, calculer la moyenne par station, jour de semaine et heure locale. Avec moins de trois observations, utiliser la moyenne du même créneau sur le réseau. Si ce groupe compte aussi moins de trois observations, utiliser la moyenne globale de la cible.
- **Comparaison.** Évaluer la référence et les modèles sur les mêmes lignes de test. Rapporter séparément l’erreur absolue moyenne (MAE) des départs et des retours en trajets par station et par heure. Les archives mensuelles permettent une évaluation rétrospective. La prévision en direct reste à tester.

## 3. Sources et dimensionnement — M1

| Source                                | Résultat du premier test                                              | Limite à traiter                                                    |
| ------------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Citi Bike GBFS                        | 2 521 stations communes, 2 334 995 octets pour les deux JSON          | Isoler 24 capacités égales à zéro avant publication                 |
| Open-Meteo, point central de New York | 48 pas horaires de prévision et 744 pas historiques pour janvier 2025 | Un point unique ne décrit pas les variations locales                |
| Trajets Citi Bike                     | Janvier 2025, 3 CSV, 414,21 Mo et 2 124 475 trajets distincts         | Valider les correspondances géographiques entre les stations       |

Avec une collecte des états chaque minute, une fiche réseau par jour et une requête de prévision par heure, le stockage brut estimé est de 1,40 Go par jour hors archives, réplication et journaux. Les écarts de publication GBFS observés sont de 60 ou 120 secondes. La cadence de collecte proposée reste à valider sur une période plus longue.

**Correspondance entre les trajets et les stations GBFS.** Les codes historiques sont rapprochés du champ `short_name` des fiches GBFS du 21 décembre 2026. Chaque ligne du tableau utilise son propre dénominateur.

| Indicateur | Janvier 2025 (M1) | Novembre 2026 (M2) |
|---|---:|---:|
| Codes de station distincts appariés / codes distincts renseignés | 2 112 / 2 277 (92,75 %) | 2 433 / 2 448 (99,39 %) |
| Départs et arrivées appariés / extrémités renseignées | 4 040 503 / 4 244 064 (95,20 %) | 7 424 918 / 7 445 301 (99,73 %) |
| Trajets avec départ et arrivée appariés / ensemble des trajets | 1 922 528 / 2 124 475 (90,49 %) | 3 695 777 / 3 729 718 (99,09 %) |

Un trajet dont seul le départ est identifié peut contribuer au décompte des départs. Pour simuler le déplacement complet, il faut aussi identifier la station d’arrivée. La dernière ligne mesure donc la couverture du rejeu avant les autres contrôles de qualité.

**Qualité des trajets de novembre 2026.** Sur 3 729 718 trajets, M2 relève 0 doublon d’identifiant, 824 rejets (0,022 %) pour une durée supérieure à 24 h et 3 728 894 lignes conformes. La station manque pour 1 856 départs (0,050 %) et 12 279 arrivées (0,329 %). Une station manquante exclut uniquement l’extrémité concernée du comptage horaire.

**Horodatage.** Les CSV de trajets utilisent l’heure locale de New York sans décalage UTC explicite. En novembre 2026, les pointes se situent à 8 h et 17 h. Les 1 137 durées initialement négatives concernent toutes l’heure répétée du 1er novembre. Après correction du changement d’heure, aucune durée ne reste négative. M2 convertit les heures en UTC une seule fois dans Silver pour permettre la jointure météo.

**Mois de référence retenu pour J2.** En novembre 2026, les deux stations sont identifiées pour 99,09 % des trajets, contre 90,49 % en janvier 2025. Le dimensionnement de `gold.hourly` pour novembre repose sur 2 443 stations et 721 heures, soit environ 1,76 million de lignes avant filtrage. Janvier 2025 reste la période de comparaison. Pour janvier, M1 et M2 vérifieront les noms et les coordonnées avant de retenir les stations.

Sources des mesures — [inventaire](sources.md), [validation M1](https://github.com/khadija-ait18/bikeflow/pull/18), [profilage M2](https://github.com/khadija-ait18/bikeflow/pull/20) et [mesures de novembre, dont le taux par trajet de 99,09 %](https://github.com/khadija-ait18/bikeflow/pull/25).

## 4. Exigences vérifiables

| Fonction attendue                  | Critère de réception                                                                                                                                                                  | Pilote |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ |
| Collecter et rejouer               | En cas de panne, reproduire le scénario à débit réglable avec des identifiants stables et des stocks simulés distincts du direct                                                      | M1     |
| Préparer les données               | Un second traitement du même lot ne crée aucun doublon. Compter les rejets et documenter les champs horaires                                                                          | M2     |
| Prévoir et rééquilibrer            | Comparer les scénarios et respecter la capacité du camion, les stocks et les places à chaque arrêt                                                                                    | M3     |
| Surveiller et alerter              | Détecter les stations vides, pleines et à faible disponibilité (seuil préventif de 20 %). Respecter les restrictions opérationnelles des stations.                                    | M4     |
| Garantir la fiabilité du streaming | Sur les 11 événements du contrat, obtenir 7 états distincts, 2 alertes critiques uniques et 1 événement rejeté. Un doublon ou un événement ancien ne doit pas altérer l'état courant. | M4     |
| Gérer le cycle de vie des alertes  | Ouvrir, actualiser et résoudre les alertes sans multiplier les notifications lorsque la situation persiste.                                                                           | M4     |
| Garantir la réactivité             | Viser une latence de traitement P95 inférieure à 30 secondes en charge nominale. Vérifier expérimentalement cet objectif.                                                             | M4     |
| Présenter les résultats            | Afficher les disponibilités, la fraîcheur des données, les alertes, les prévisions H+1 et les tournées de rééquilibrage, en distinguant direct et simulation.                         | M4     |

## 5. Architecture cible — M2 et M4

Le producteur Python envoie les états à Kafka selon le [contrat station.status.v1](../contracts/station.status.v1.md). Spark Structured Streaming alimente les états et alertes MongoDB. Le flux historique passe par Delta Lake Bronze, Silver et Gold pour les agrégats horaires, les prévisions et les tournées. Airflow orchestre les traitements planifiés. Le tableau de bord réunit les résultats.

**Contrat Kafka publié.** La [PR #13](https://github.com/khadija-ait18/bikeflow/pull/13) a intégré le [JSON Schema de `station.status.v1`](https://github.com/khadija-ait18/bikeflow/blob/main/contracts/station.status.v1/schema.json) dans `main`. La clé Kafka est le `station_id` GBFS en texte UTF-8. Le schéma impose les 14 champs et vérifie le format de `event_id`. Le producteur calcule cet identifiant par SHA-256 sans inclure `ingest_time`, afin de conserver le même identifiant lors d’un renvoi. Les 33 tests locaux du contrat ont réussi. Le test de bout en bout avec Kafka reste à réaliser.

### Traitement mensuel et interfaces — M2

Le [guide d’infrastructure](infra.md) décrit l’environnement commun. La [spécification M2](https://github.com/khadija-ait18/bikeflow/blob/main/docs/specification_m2.md), intégrée à `main` par la [PR #25](https://github.com/khadija-ait18/bikeflow/pull/25), précise les traitements à réaliser. La [PR #22](https://github.com/khadija-ait18/bikeflow/pull/22) présente l’architecture cible.

| Étape | Traitement proposé | Contrôle de réception |
|---|---|---|
| Bronze | Archiver les 13 colonnes en texte avec le mois source, le fichier, la date de chargement et le manifeste. Conserver la météo et les fiches GBFS datées. | Vérifier le volume du lot et préserver les codes comme `6131.10`. |
| Silver | Convertir les heures de New York en UTC, dédupliquer par `trip_id` et isoler les rejets avec leurs motifs. | Retrouver le total Bronze en additionnant lignes conformes du lot, rejets et doublons écartés. Tester les heures répétées au changement d’heure. |
| Gold | Produire une ligne par station et heure avec départs, retours, météo et décalages de 1, 24 et 168 heures. | Contrôler l’unicité et les totaux. Distinguer zéro trajet et historique indisponible. |
| Airflow | Charger un mois, contrôler, agréger puis exporter vers M3 et M4. Le streaming reste indépendant. | Après interruption, rejouer le lot sans doublon. En cas de contrôle bloquant, conserver la dernière version Gold valide. |

**Contrats publiés.** La [PR #20](https://github.com/khadija-ait18/bikeflow/pull/20) a intégré dans `main` les schémas de [`silver.trips`](https://github.com/khadija-ait18/bikeflow/blob/main/contracts/silver.trips/schema.json), avec une ligne par `trip_id`, et de [`gold.hourly`](https://github.com/khadija-ait18/bikeflow/blob/main/contracts/gold.hourly/schema.json), avec une ligne par couple (`station_id`, `hour_start`).

**Clés de jointure.** Dans Silver et Gold, `station_id` désigne le code historique associé à `short_name`. Dans Kafka, il désigne l’identifiant GBFS. M2 propose une table de correspondance datée avec nom, coordonnées et capacité pour M1, M3 et M4. Signaler les codes non résolus et éviter toute association automatique par proximité.

**Alignement météo.** Pour décrire une heure passée commençant à `h`, utiliser la température à `h` et les précipitations à `h + 1 h` car [Open-Meteo cumule la pluie sur l’heure précédente](https://open-meteo.com/en/docs/historical-weather-api). M1 et M2 doivent conserver la borne finale pour cette jointure. L’export initial de 744 lignes de janvier nécessite le point supplémentaire de 05 h UTC le 1er février, disponible dans le JSON étendu.

**Écritures Delta proposées par M2.** Les PR #22 et #25 décrivent désormais la même stratégie de relance.

| Couche | Partition | Règle d’écriture |
|---|---|---|
| Bronze et quarantaine | `_ingest_month` (mois source) | `replaceWhere` remplace uniquement le lot du mois traité. |
| Silver · `silver.trips` | `start_date` (date UTC de départ) | Dédupliquer le lot puis appliquer `MERGE` sur `trip_id`. |
| Gold · `gold.hourly` | `hour_date` (date UTC du créneau) | Appliquer `MERGE` sur (`station_id`, `hour_start`). Limiter la suppression des lignes obsolètes aux heures recalculées pour préserver les autres périodes. |

**Points à confirmer.** Vérifier que les traitements J2 respectent les contrats publiés. Vérifier le recalcul aux frontières de mois, le seuil d’arrêt proposé au-delà de 1 % de rejets et le traitement des trajets de plus de 24 h. Confirmer avec M4 l’éventuel archivage Kafka en Bronze.

### 5.1. Traitement temps réel et règles d'alerte — M4

Spark Structured Streaming consomme le topic `station.status.v1`, valide les 14 champs obligatoires du contrat et calcule les indicateurs de disponibilité. Les messages invalides sont isolés avec leur motif de rejet.

Les taux de disponibilité des vélos et des places sont calculés séparément par rapport à la capacité de la station.

| Alerte    | Conditions cumulatives                                                                                            | Gravité    |
| --------- | ----------------------------------------------------------------------------------------------------------------- | ---------- |
| EMPTY     | Station installée, location autorisée, aucun vélo disponible                                                      | Critique   |
| FULL      | Station installée, retour autorisé, aucune place disponible                                                       | Critique   |
| LOW_BIKES | Station installée, location autorisée, disponibilité des vélos strictement positive et inférieure ou égale à 20 % | Préventive |
| LOW_DOCKS | Station installée, retour autorisé, disponibilité des places strictement positive et inférieure ou égale à 20 %   | Préventive |

Le seuil relatif de 20 % permet d'adapter la détection des faibles disponibilités à la capacité de chaque station. Il constitue une hypothèse métier initiale, configurable et à évaluer expérimentalement. Les alertes critiques sont prioritaires sur les alertes préventives.

Les restrictions de location et de retour sont respectées indépendamment. Les stations non installées ou entièrement fermées restent visibles dans le tableau de bord, mais ne déclenchent aucune alerte de rupture.

Les alertes persistantes sont actualisées sans création systématique d'une nouvelle alerte. Leur résolution est enregistrée lorsque la situation revient à la normale ou que le service correspondant ferme.

### 5.2. Fiabilité et stockage — M4

- Déduplication des observations par `event_id`.
- Conservation du dernier état par couple (`source`, `station_id`) selon `event_time`.
- Interdiction pour une observation ancienne d'écraser un état plus récent.
- Tolérance initiale de retard de 10 minutes pour les opérations Spark avec watermark, en séparant les horloges du direct et du rejeu.
- Écritures idempotentes dans MongoDB et checkpoints persistants pour la reprise après interruption.
- Séparation des états et des alertes du direct et de la simulation.

**Livrables M4 intégrés à `main`.** La [PR #15](https://github.com/khadija-ait18/bikeflow/pull/15) fournit le prototype local de streaming. La [PR #26](https://github.com/khadija-ait18/bikeflow/pull/26) publie les contrats MongoDB et leurs tests. Le dossier [`contracts/`](../contracts/README.md) sert de référence commune pour les formats échangés. Les écritures MongoDB restent à vérifier de bout en bout.

| Collection | Usage |
|---|---|
| [`station_state`](../contracts/station_state/schema.json) | Conserver le dernier état par source et par station. |
| [`alerts`](../contracts/alerts/schema.json) | Suivre chaque épisode d’alerte jusqu’à sa résolution. |
| [`rejected_events`](../contracts/rejected_events/schema.json) | Diagnostiquer les messages invalides et leur motif de rejet. |

**Interfaces à confirmer en équipe** conformément à l’[architecture](architecture.md).

- **M2 et M4.** L’étape d’export du DAG Airflow de M2 produirait les tables Gold au format Parquet pour que le tableau de bord puisse les lire sans démarrer Spark.
- **M3 et M4.** Pour préparer les tournées, M3 disposerait d’un accès en lecture seule à `station_state`. La table de correspondance relierait les codes historiques aux identifiants GBFS. M4 conserverait la responsabilité des écritures.

### 5.3. Réactivité et dimensionnement — M4

Sur la base des 2 521 stations communes identifiées par M1, la charge maximale théorique d'une publication par station et par minute est de 2 521 événements par minute, soit environ 42 événements par seconde en moyenne.

Le traitement utilisera initialement des micro-batches de 10 secondes. L'objectif de latence P95 est inférieur à 30 secondes en charge nominale. Des tests de charge à 100 et 500 événements par seconde, ainsi qu'un test d'arrivée groupée des observations, permettront d'évaluer les limites du pipeline.

Ces paramètres constituent des objectifs de conception et non des performances déjà mesurées.

### 5.4. Tableau de bord décisionnel — M4

Le tableau de bord Streamlit présentera :

- Les indicateurs globaux de disponibilité du réseau.
- Une carte des stations et de leur état opérationnel.
- Les alertes actives, classées par gravité et filtrables.
- La date de dernière observation et la fraîcheur des données.
- Les prévisions de départs et de retours à H+1 produites par M3.
- Les tournées de rééquilibrage et leurs indicateurs d'évaluation.
- Un filtre distinguant les modes live et replay.

Le rafraîchissement automatique est initialement fixé à 15 secondes. En direct, une observation est considérée comme retardée au-delà de 2 minutes et obsolète au-delà de 5 minutes. Ces seuils tiennent compte des fréquences de publication observées par M1 et seront ajustables.

En simulation, la fraîcheur est évaluée relativement à l'horloge du rejeu.

L'affichage géographique et l'intégration des résultats de M3 nécessitent des interfaces communes pour les identifiants, les coordonnées des stations, les prévisions et les tournées. M3 prévoit de définir les contrats de sortie `gold.predictions` et `gold.routes` au J2 avec M2 et M4.

Voir les [spécifications fonctionnelles et techniques M4](specification_m4.md) pour les détails et les scénarios de validation.

## 6. Conditions d’utilisation et risques — M1 et équipe

### Sources et droits de réutilisation

- **Citi Bike.** Utiliser les interfaces officielles. La [licence, section 2](https://citibikenyc.com/data-sharing-policy) limite notamment la diffusion autonome, l’extraction et les rapprochements avec l’identité des clients. Les clauses 2(g) et 2(h) interdisent de suggérer une affiliation et encadrent l’usage des marques. Afficher « BikeFlow est un projet universitaire indépendant, sans affiliation avec l’exploitant » et exclure les logos et marques sans autorisation écrite. L’exploitant peut résilier la licence à tout moment selon la section 7. Garder les trajets détaillés et les archives hors du dépôt public. Faire préciser avec l’encadrement la portée de la clause 2(e) pour l’analyse envisagée. Examiner aussi les 1 680 lignes agrégées réelles de [l’échantillon M2](https://github.com/khadija-ait18/bikeflow/pull/20) déjà publié. Si leur diffusion reste incertaine, proposer des données synthétiques pour les tests publics.
- **Open-Meteo.** Pour l’[accès gratuit non commercial](https://open-meteo.com/en/terms), rester sous 600 appels par minute, 5 000 par heure et 10 000 par jour. Mutualiser les appels entre stations et journaliser les limitations. Inclure dans les rapports et le tableau de bord un crédit adapté aux transformations réalisées, par exemple « Données météo [Open-Meteo](https://open-meteo.com/), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), horaires convertis et données agrégées par BikeFlow ».

### Protection des personnes et sécurité

Les CSV ne comportent pas de nom d’abonné. Les heures et positions précises peuvent néanmoins faciliter une identification indirecte. Limiter l’usage à la prévision par station et au rééquilibrage. Pour les trajets historiques, réserver les coordonnées individuelles aux couches Bronze et Silver à accès restreint. Seuls les agrégats par station et par heure alimentent `gold.hourly` et les vues historiques du tableau de bord. Restreindre l’accès aux trajets détaillés, exclure les croisements nominatifs et contrôler les faibles effectifs avant toute publication.

Au regard des [conditions rappelées par la CNDP pour la loi 09-08](https://www.cndp.ma/conditions/), faire vérifier avec l’encadrement la qualification des données, les responsabilités, la durée de conservation, les éventuelles formalités et les transferts liés à l’hébergement à l’étranger. Consigner les décisions avant diffusion. Cette analyse préliminaire reste à valider.

### Fiabilité opérationnelle
- Prévenir les erreurs temporelles en conservant l’heure UTC et la date de collecte. Pour une simulation de prévision, exclure toute météo future inconnue à la décision.
- Prévenir les fausses alertes en respectant les restrictions opérationnelles des stations et en isolant les observations invalides.
- Signaler explicitement les données obsolètes afin d'éviter des décisions de rééquilibrage fondées sur un état ancien.
- Limiter les effets des doublons, des événements tardifs et des interruptions du pipeline par des écritures idempotentes, des contrôles temporels et des checkpoints persistants.
- Ne pas versionner les secrets de connexion ni les flux bruts dans GitHub. Distinguer clairement les observations réelles, les données simulées et les résultats de prévision.

### Déclaration d’usage de l’IA

Pour la contribution M1, Khaoula a utilisé Codex pour préparer du code Python, des tests, les contrats et la documentation, ainsi que pour relire les interfaces et effectuer des opérations Git. Les mesures proviennent des exécutions sur les sources indiquées. Chaque membre complétera la déclaration du rapport avec ses usages et devra pouvoir expliquer ses choix et son code.

## 7. Validation du jalon

- [x] M1 a documenté la validation des sources (PR #18) et publié le contrat Kafka avec ses tests (PR #13).
- [ ] M2 valide le schéma d’architecture et les interfaces.
- [ ] L’équipe valide l’intégration du protocole M3 de la PR #17 et précise les bornes UTC du découpage.
- [x] M4 a défini les règles d'alerte, les exigences de fiabilité, les besoins du tableau de bord et les critères de réception. Les paramètres proposés et les interfaces restent soumis à la validation collective.
- [ ] L’équipe approuve cette version et documente les points ouverts.
- [ ] Après intégration, publier le tag J1 et transmettre le rapport de suivi.
