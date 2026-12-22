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

| Source | Résultat du premier test | Limite à traiter |
|---|---|---|
| Citi Bike GBFS | 2 521 stations communes, 2 334 995 octets pour les deux JSON | Isoler 24 capacités égales à zéro avant publication |
| Open-Meteo, point central de New York | 48 pas horaires de prévision et 744 pas historiques pour janvier 2025 | Un point unique ne décrit pas les variations locales |
| Trajets Citi Bike | Janvier 2025, 3 CSV, 414,21 Mo et 2 124 475 trajets distincts | Valider les correspondances géographiques et le fuseau des horaires |

Avec une collecte des états chaque minute, une fiche réseau par jour et une requête de prévision par heure, le stockage brut estimé est de 1,40 Go par jour hors archives, réplication et journaux. Les écarts de publication GBFS observés sont de 60 ou 120 secondes. La cadence de collecte proposée reste à valider sur une période plus longue.

Pour le rejeu, 1 922 528 trajets (90,49 %) ont deux codes associés chacun à une fiche GBFS unique via `short_name`. Les codes historiques ne correspondent pas directement à `station_id`. M1 et M2 vérifieront les noms et les coordonnées avant de retenir les stations. Si les trajets sont horodatés en heure de New York, utiliser la série météo couvrant janvier local et convertir les heures en UTC pour la jointure.

Voir l’[inventaire](sources.md) et le [rapport de validation proposé dans la PR #18](https://github.com/khadija-ait18/bikeflow/pull/18) pour les mesures et leurs limites.

## 4. Exigences vérifiables

| Fonction attendue | Critère de réception | Pilote |
|---|---|---|
| Collecter et rejouer | En cas de panne, reproduire le scénario à débit réglable avec des identifiants stables et des stocks simulés distincts du direct | M1 |
| Préparer les données | Un second traitement du même lot ne crée aucun doublon. Compter les rejets et documenter les champs horaires | M2 |
| Prévoir et rééquilibrer | Comparer les scénarios et respecter la capacité du camion, les stocks et les places à chaque arrêt | M3 |
| Surveiller et alerter | Tester station vide, pleine, fermée, doublon et événement tardif. Un renvoi ne crée pas une seconde alerte | M4 |
| Présenter les résultats | Afficher disponibilité, fraîcheur, alertes, prévisions et tournée en distinguant direct et simulation | M4 |

## 5. Architecture cible — M2 et M4

Le producteur Python envoie les états à Kafka selon le [contrat station.status.v1](../contracts/station.status.v1.md). Spark Structured Streaming alimente les états et alertes MongoDB. Le flux historique passe par Delta Lake Bronze, Silver et Gold pour les agrégats horaires, les prévisions et les tournées. Airflow orchestre les traitements planifiés. Le tableau de bord réunit les résultats.

M2 complétera le [guide d’infrastructure](infra.md) par les choix de partitionnement et de reprise. M4 doit confirmer le traitement des événements tardifs, le seuil préventif proposé de 20 % et la priorité des alertes critiques.

## 6. Conditions d’utilisation et risques — M1 et équipe

- [Citi Bike](https://citibikenyc.com/data-sharing-policy) encadre la redistribution des données. Conserver les archives et réponses brutes hors du dépôt public. Partager les scripts, les mesures agrégées et les liens de téléchargement.
- [Open-Meteo](https://open-meteo.com/en/terms) réserve l’accès gratuit aux usages non commerciaux sous quotas. Créditer Open-Meteo et conserver la provenance des données. Mutualiser les requêtes entre stations.
- Limiter les données aux besoins du projet. Éviter toute tentative d’identification des usagers. Vérifier avec l’équipe les obligations applicables, notamment au regard de la loi 09-08, avant diffusion.
- Prévenir les erreurs temporelles en conservant l’heure UTC et la date de collecte. Pour une simulation de prévision, exclure toute météo future inconnue à la décision.

## 7. Validation du jalon

- [x] M1 a mesuré les volumes et documenté les conditions d’accès dans la PR #18.
- [ ] M2 valide le schéma d’architecture et les interfaces.
- [ ] M3 valide les cibles et le protocole d’évaluation.
- [ ] M4 valide les règles d’alerte et les besoins du tableau de bord.
- [ ] L’équipe approuve cette version et documente les points ouverts.
- [ ] Après intégration, publier le tag J1 et transmettre le rapport de suivi.
