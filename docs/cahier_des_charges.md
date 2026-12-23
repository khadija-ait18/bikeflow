# BikeFlow — Cahier des charges

**J1 · [Issue #8](https://github.com/khadija-ait18/bikeflow/issues/8) · Version de travail à relire en équipe**  
Coordination M1 — Khaoula El Kadiri

## 1. Problème et périmètre

À New York, une station vide empêche un départ et une station pleine empêche un retour. BikeFlow doit aider l’opérateur à déterminer où intervenir dans l’heure à venir et combien de vélos déplacer. La démonstration proposée porte sur 50 à 100 stations et un camion simulé. Ce périmètre doit être validé après rapprochement de l’historique et des stations actuelles.

## 2. Questions métier et évaluation — M3

Quelles stations risquent de manquer de vélos ou de places à H+1 ? Une tournée fondée sur la prévision réduit-elle les ruptures à un coût de déplacement acceptable ?

Comparer les erreurs absolues moyennes des prévisions de départs et de retours à une référence simple sur une période ultérieure à l’entraînement. Comparer ensuite les scénarios avec et sans tournée sur les mêmes stocks et demandes. Mesurer les ruptures, les demandes simulées non servies et les kilomètres. Les trajets réalisés ne révèlent pas toute la demande non satisfaite.

Voir la [problématique de M3](problem_statement.md). M3 et M2 doivent confirmer les bornes de l’heure cible, le découpage temporel et les variables disponibles à la décision.

## 3. Sources et dimensionnement — M1

| Source                                | Résultat du premier test                                              | Limite à traiter                                                    |
| ------------------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Citi Bike GBFS                        | 2 521 stations communes, 2 334 995 octets pour les deux JSON          | Isoler 24 capacités égales à zéro avant publication                 |
| Open-Meteo, point central de New York | 48 pas horaires de prévision et 744 pas historiques pour janvier 2025 | Un point unique ne décrit pas les variations locales                |
| Trajets Citi Bike                     | Janvier 2025, 3 CSV, 414,21 Mo et 2 124 475 trajets distincts         | Valider les correspondances géographiques et le fuseau des horaires |

Avec une collecte des états chaque minute, une fiche réseau par jour et une requête de prévision par heure, le stockage brut estimé est de 1,40 Go par jour hors archives, réplication et journaux. Les écarts de publication GBFS observés sont de 60 ou 120 secondes. La cadence de collecte proposée reste à valider sur une période plus longue.

Pour le rejeu, 1 922 528 trajets (90,49 %) ont deux codes associés chacun à une fiche GBFS unique via `short_name`. Les codes historiques ne correspondent pas directement à `station_id`. M1 et M2 vérifieront les noms et les coordonnées avant de retenir les stations. Si les trajets sont horodatés en heure de New York, utiliser la série météo couvrant janvier local et convertir les heures en UTC pour la jointure.

Voir l’[inventaire](sources.md) et le [rapport de validation proposé dans la PR #18](https://github.com/khadija-ait18/bikeflow/pull/18) pour les mesures et leurs limites.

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

M2 complétera le [guide d'infrastructure](infra.md) par les choix de partitionnement et de reprise.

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

Trois collections MongoDB principales sont proposées : `station_states` pour les derniers états, `alerts` pour le suivi des alertes et `rejected_events` pour les données invalides.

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

L'affichage géographique et l'intégration des résultats de M3 nécessitent des interfaces communes pour les identifiants, les coordonnées des stations, les prévisions et les tournées.

Voir les [spécifications fonctionnelles et techniques M4](specification_m4.md) pour les détails et les scénarios de validation.

## 6. Conditions d’utilisation et risques — M1 et équipe

- [Citi Bike](https://citibikenyc.com/data-sharing-policy) encadre la redistribution des données. Conserver les archives et réponses brutes hors du dépôt public. Partager les scripts, les mesures agrégées et les liens de téléchargement.
- [Open-Meteo](https://open-meteo.com/en/terms) réserve l’accès gratuit aux usages non commerciaux sous quotas. Créditer Open-Meteo et conserver la provenance des données. Mutualiser les requêtes entre stations.
- Limiter les données aux besoins du projet. Éviter toute tentative d’identification des usagers. Vérifier avec l’équipe les obligations applicables, notamment au regard de la loi 09-08, avant diffusion.
- Prévenir les erreurs temporelles en conservant l’heure UTC et la date de collecte. Pour une simulation de prévision, exclure toute météo future inconnue à la décision.
- Prévenir les fausses alertes en respectant les restrictions opérationnelles des stations et en isolant les observations invalides.
- Signaler explicitement les données obsolètes afin d'éviter des décisions de rééquilibrage fondées sur un état ancien.
- Limiter les effets des doublons, des événements tardifs et des interruptions du pipeline par des écritures idempotentes, des contrôles temporels et des checkpoints persistants.
- Ne pas versionner les secrets de connexion ni les flux bruts dans GitHub. Distinguer clairement les observations réelles, les données simulées et les résultats de prévision.

## 7. Validation du jalon

- [x] M1 a mesuré les volumes et documenté les conditions d’accès dans la PR #18.
- [ ] M2 valide le schéma d’architecture et les interfaces.
- [ ] M3 valide les cibles et le protocole d’évaluation.
- [x] M4 a défini les règles d'alerte, les exigences de fiabilité, les besoins du tableau de bord et les critères de réception. Les paramètres proposés et les interfaces restent soumis à la validation collective.
- [ ] L’équipe approuve cette version et documente les points ouverts.
- [ ] Après intégration, publier le tag J1 et transmettre le rapport de suivi.
