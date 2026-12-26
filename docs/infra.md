# Infrastructure BikeFlow : guide de l'environnement Docker

**Propriétaire :** M2. **Public :** toute l'équipe.

Ce document explique ce que lance `docker-compose.yml`, comment l'image Spark est construite, ce
que font le `Makefile` et le smoke test, les problèmes déjà rencontrés et les erreurs les plus
probables, avec leur solution.

---

## 1. Vue d'ensemble

```
                ┌───────────── réseau Docker « bikeflow » ─────────────┐
 hôte           │                                                      │
 localhost:9092 ─┼─► kafka (KRaft)  ◄── kafka:29092 ──┐                  │
 localhost:4040 ─┼─► spark (PySpark + Delta) ─────────┤──► mongo:27017   │
 localhost:27017─┼─► mongo                            │                  │
 localhost:8090 ─┼─► airflow ──► airflow-db (Postgres, non exposé)       │
                └──────────────────────────────────────────────────────┘
 ./            → monté dans spark (/opt/bikeflow) et airflow (/opt/bikeflow, lecture seule)
 ./data        → données locales (Delta, CSV…), ignoré par git
```

Les services sont rangés en **profils**. Un service ne démarre que si son profil est demandé :

| Profil      | Services lancés           | Commande             |
|-------------|---------------------------|----------------------|
| `streaming` | kafka                     | `make up-streaming`  |
| `spark`     | spark                     | `make up-spark`      |
| `mongo`     | mongo                     | `make up-mongo`      |
| `airflow`   | airflow-db, airflow       | `make up-airflow`    |
| `all`       | les cinq                  | `make up-all`        |

On peut cumuler les profils : `make up-streaming` puis `make up-mongo` laisse les deux tourner.

Toutes les valeurs variables (ports, mots de passe, UID) viennent du fichier `.env`, copié depuis
`.env.example`. `.env` n'est jamais commité.

---

## 2. Les services de `docker-compose.yml`

### kafka : le bus de messages

| | |
|---|---|
| **Rôle** | Reçoit les messages du producteur GBFS et du rejeu (M1), lus par Spark Streaming (M4). |
| **Image** | `apache/kafka:3.9.2` (image officielle Apache) |
| **Mode** | **KRaft**, un seul nœud qui est à la fois *broker* et *controller* : pas de ZooKeeper. |
| **Ports** | `9092` sur l'hôte. Depuis un autre conteneur : `kafka:29092`. Le port `9093` (controller) reste interne. |
| **Profil** | `streaming`, `all` |
| **Mémoire** | limite 1 Go, tas Java fixé à 512 Mo |
| **Données** | volume nommé `kafka-data` (les topics survivent à un `make down`) |
| **Healthcheck** | `kafka-broker-api-versions.sh` doit répondre sur `localhost:9092` |

Pourquoi deux adresses ? Kafka renvoie au client l'adresse à laquelle se reconnecter
(*advertised listener*). Un programme sur l'hôte doit recevoir `localhost:9092`, un conteneur
doit recevoir `kafka:29092`. Il y a donc deux listeners : `EXTERNAL` (hôte) et `INTERNAL` (réseau
Docker). Le facteur de réplication est forcé à 1 parce qu'il n'y a qu'un broker. Le nombre de
partitions par défaut est 3.

### spark : le poste de travail PySpark + Delta Lake

| | |
|---|---|
| **Rôle** | Exécuter les jobs PySpark : lakehouse Bronze/Silver/Gold (M2), ML (M3), Structured Streaming (M4), et les tests. |
| **Image** | `bikeflow/spark:3.5.3-delta3.2.1`, **construite localement** depuis `docker/spark/Dockerfile` (voir section 3) |
| **Port** | `4040` : Spark UI, **visible seulement pendant qu'une SparkSession tourne** |
| **Profil** | `spark`, `all` |
| **Mémoire** | limite 4 Go (driver Spark à 2 Go, le reste pour Python) |
| **Volumes** | `./` → `/opt/bikeflow`, `./data` → `/opt/bikeflow/data` |
| **Variables utiles** | `KAFKA_BOOTSTRAP_SERVERS=kafka:29092`, `MONGO_URI`, `MONGO_DB`, `BIKEFLOW_DATA_DIR=/opt/bikeflow/data` |
| **Healthcheck** | `python -c "import pyspark, delta, kafka, pymongo"` |

Le conteneur ne lance rien tout seul (`sleep infinity`). On y exécute ses scripts :

```bash
docker compose exec spark python lakehouse/bronze/mon_job.py
docker compose exec spark bash        # shell interactif
```

Il tourne avec **ton UID** (`HOST_UID`/`HOST_GID` de `.env`) : les fichiers écrits dans `./data`
t'appartiennent, sans avoir besoin de `sudo` pour les supprimer.

### mongo : la base de l'état temps réel

| | |
|---|---|
| **Rôle** | Stocker l'état courant des stations (`station_state`) et les alertes (`alerts`), lus par le dashboard (M4). |
| **Image** | `mongo:8.0.40` |
| **Port** | `27017` |
| **Profil** | `mongo`, `all` |
| **Mémoire** | limite 1 Go ; cache WiredTiger réduit à 0,25 Go (`--wiredTigerCacheSizeGB`) |
| **Données** | volume nommé `mongo-data` |
| **Authentification** | utilisateur root `MONGO_ROOT_USER` / `MONGO_ROOT_PASSWORD` (définis dans `.env`) |
| **Healthcheck** | `mongosh --eval "db.adminCommand('ping').ok"` |

Chaînes de connexion :

```
depuis l'hôte      : mongodb://bikeflow:<mot_de_passe>@localhost:27017/?authSource=admin
depuis un conteneur: mongodb://bikeflow:<mot_de_passe>@mongo:27017/?authSource=admin   (= $MONGO_URI)
```

### airflow-db : la base de métadonnées d'Airflow

| | |
|---|---|
| **Rôle** | PostgreSQL où Airflow enregistre les DAG, les exécutions et l'état des tâches. Aucune donnée métier. |
| **Image** | `postgres:16-alpine` (comme au lab 7) |
| **Port** | **non publié** sur l'hôte ; `airflow-db:5432` sur le réseau Docker |
| **Profil** | `airflow`, `all` |
| **Mémoire** | limite 512 Mo |
| **Données** | volume nommé `airflow-db-data` |
| **Healthcheck** | `pg_isready` |

### airflow : l'orchestrateur

| | |
|---|---|
| **Rôle** | Planifier et lancer les DAG (collecte, couches du lakehouse, contrôles qualité). |
| **Image** | `apache/airflow:3.3.2-python3.12` (comme au lab 7) |
| **Mode** | `standalone` : api-server (UI), scheduler, dag-processor et triggerer dans un seul conteneur, avec **LocalExecutor** et Postgres |
| **Port** | `8090` sur l'hôte (comme au lab 7) → 8080 dans le conteneur |
| **Profil** | `airflow`, `all` |
| **Mémoire** | limite 3 Go (environ 1 Go mesuré au repos) |
| **Volumes** | `./airflow/dags` → `/opt/airflow/dags`, `./airflow/logs` → `/opt/airflow/logs`, `./data` → `/opt/airflow/data`, `./` → `/opt/bikeflow` (lecture seule) |
| **Healthcheck** | `curl http://localhost:8080/api/v2/monitor/health` ; jusqu'à 90 s de démarrage |
| **Connexion** | utilisateur `admin`, mot de passe généré au démarrage : `make airflow-password` |

Il ne démarre qu'une fois `airflow-db` en bonne santé (`depends_on: condition: service_healthy`).
Un nouveau fichier de DAG est pris en compte en **30 s au plus** (`REFRESH_INTERVAL`).

### Récapitulatif

| Service    | Image                              | Port hôte | Adresse interne     | Profil              | Mémoire max | Propriétaire |
|------------|------------------------------------|-----------|---------------------|---------------------|-------------|--------------|
| kafka      | `apache/kafka:3.9.2`               | 9092      | `kafka:29092`       | streaming, all      | 1 Go        | M1           |
| spark      | `bikeflow/spark:3.5.3-delta3.2.1`  | 4040      | —                   | spark, all          | 4 Go        | M2           |
| mongo      | `mongo:8.0.40`                     | 27017     | `mongo:27017`       | mongo, all          | 1 Go        | M4           |
| airflow-db | `postgres:16-alpine`               | —         | `airflow-db:5432`   | airflow, all        | 512 Mo      | M2           |
| airflow    | `apache/airflow:3.3.2-python3.12`  | 8090      | `airflow:8080`      | airflow, all        | 3 Go        | M2           |

Avec le profil `all`, le total des limites est de 9,5 Go sur les 16 Go du Codespace. Au repos,
environ 1,8 Go sont réellement utilisés ; Spark monte à environ 1 Go pendant le smoke test.

### Pourquoi ces versions ?

- **Airflow 3.3.2, Postgres 16, kafka-python 3.0.12, pymongo 4.10.1** : exactement celles des
  labs 6 et 7.
- **Kafka 3.9.2** : le cluster des labs fait tourner Kafka avec ZooKeeper dans une image Hadoop.
  Le projet demande KRaft, d'où l'image officielle `apache/kafka`, dernière version 3.x.
- **Spark 3.5.3 + Delta 3.2.1** : l'image des labs embarque Spark 3.2.4 et Python 3.8, sans Delta
  (Delta est utilisé sur Databricks au lab 3). Delta 3.2.1 est compilé contre Spark 3.5.3 et
  exige `pyspark>=3.5.3,<3.6`. Python 3.12 est le même que dans l'image Airflow.
- **MongoDB 8.0** : les labs utilisent Atlas, qui est en 8.0 ; pymongo 4.10 supporte cette version.
- **numpy 1.26 / pandas 2.2 / pyarrow 17** : les versions les plus sûres pour PySpark 3.5
  (conversions Arrow, pandas-on-Spark).

---

## 3. Le Dockerfile Spark (`docker/spark/Dockerfile`)

L'image commune sert à **tous** les jobs Python de l'équipe, pas seulement à Spark. Étape par
étape :

1. **Base `python:3.12-slim-bookworm`**. Debian 12 est choisie explicitement parce qu'elle
   fournit Java 17. Debian 13 (le `slim` par défaut aujourd'hui) n'a plus que Java 21, que
   Spark 3.5 ne supporte pas officiellement.
2. **Java 17** (`openjdk-17-jre-headless`), plus `procps` (utilisé par les scripts Spark), `curl`
   et `tini` (un mini-init qui transmet proprement les signaux d'arrêt). `JAVA_HOME` pointe vers
   un lien `/opt/java`, ce qui marche aussi bien sur processeur Intel/AMD que ARM.
3. **`pip install -r requirements.txt`** : toutes les bibliothèques figées du projet (PySpark,
   delta-spark, kafka-python, pymongo, pandas, scikit-learn, streamlit, jsonschema, pytest…).
   PySpark installé par pip contient déjà le moteur Spark complet : pas besoin d'un cluster.
4. **Téléchargement des JAR** dans le dossier `jars/` de PySpark :
   `delta-spark`, `delta-storage` (Delta Lake), `spark-sql-kafka-0-10`,
   `spark-token-provider-kafka-0-10`, `kafka-clients 3.4.1`, `commons-pool2` (lecture/écriture
   Kafka depuis Spark). Ils sont donc **toujours chargés** : inutile d'écrire
   `--packages ...` ou `configure_spark_with_delta_pip`, et rien n'est téléchargé au lancement.
5. **Utilisateur `bikeflow`** créé avec l'UID/GID de l'hôte (*build args* `HOST_UID`/`HOST_GID`
   lus dans `.env`). Voir le problème n° 3 en section 6.
6. **`spark-defaults.conf`** copié dans `/opt/spark-conf` (`SPARK_CONF_DIR`). Il active Delta
   pour toute SparkSession :
   - `spark.sql.extensions` et `spark.sql.catalog.spark_catalog` : Delta ;
   - `spark.sql.session.timeZone=UTC` et `-Duser.timezone=UTC` : tout en UTC ;
   - `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=8` (au lieu de 200, adapté à une
     seule machine) ;
   - `spark.sql.warehouse.dir` dans `data/`, pour ne pas polluer le dépôt.
7. **Commande par défaut `sleep infinity`** : le conteneur reste disponible pour des
   `docker compose exec`.

Résultat : une SparkSession minimale suffit.

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("mon_job").getOrCreate()      # Delta déjà actif
df.write.format("delta").mode("append").save("/opt/bikeflow/data/bronze/trips")
```

Après **toute** modification de `requirements.txt` ou de `docker/spark/`, il faut reconstruire
l'image : `make build`, puis `make up-spark`. Taille de l'image : environ 2 Go. Premier build :
environ 2 min.

---

## 4. Le Makefile

| Commande | Ce qu'elle fait |
|---|---|
| `make` ou `make help` | Liste les cibles. |
| `make up-<profil>` | Vérifie que `.env` existe, crée `data/tmp` et `airflow/logs`, puis lance `docker compose --profile <profil> up -d --build --wait`. **Rend la main seulement quand tous les healthchecks sont verts** (300 s au maximum). |
| `make down` | Arrête et supprime **tous** les conteneurs, quel que soit le profil. Les volumes (topics Kafka, base Mongo, base Airflow) sont **conservés**. |
| `make logs` / `make logs S=kafka` | Suit les logs de tous les services, ou d'un seul. |
| `make ps` | État des conteneurs et de leurs healthchecks. |
| `make build` | Reconstruit l'image Spark. |
| `make config` | Valide la syntaxe de `docker-compose.yml`. |
| `make smoke` | Lance `scripts/smoke_test.sh`. |
| `make test` | Lance `pytest tests` dans un conteneur Spark **jetable** (`run --rm --no-deps`), donc dans le même environnement que les jobs. Pas besoin que le profil spark tourne. Une partie seulement : `make test TESTS=tests/test_vacuum.py`. |
| `make bronze MONTH=AAAAMM` | Charge un mois de trajets en Delta Bronze, dans un conteneur Spark jetable (voir [`lakehouse.md`](lakehouse.md)). |
| `make silver MONTH=AAAAMM` | Construit `silver.trips` pour ce mois, les rejets et le rapport qualité. |
| `make station-mapping MONTH=AAAAMM` | Régénère `reference/station_mapping.csv` (versionnée, sans compte de trajets) et la table détaillée locale `data/reference/station_mapping_AAAAMM.csv` (voir [`reference/`](../reference/README.md)). |
| `make vacuum` | Purge les anciennes versions des tables Bronze et Silver. `RETAIN_HOURS=168` par défaut ; moins exige `FORCE=1` (voir [`lakehouse.md`](lakehouse.md)). |
| `make airflow-password` | Affiche le mot de passe du compte `admin` d'Airflow. |

Pourquoi passer par `make` plutôt que par `docker compose up` directement ? Parce que `make`
crée les dossiers montés **avant** Docker. Sinon Docker les crée au nom de `root` (voir les
erreurs E5 et E6 en section 7).

---

## 5. Le smoke test (`scripts/smoke_test.sh`)

Il vérifie, pour chaque service **démarré**, qu'il fait vraiment son travail, au-delà du simple
« le conteneur tourne » :

| Service | Test | Succès si… |
|---|---|---|
| kafka | crée le topic `bikeflow.smoke-test`, le liste, puis le supprime | le topic apparaît dans la liste |
| spark | écrit une table Delta de 100 lignes dans `data/tmp/smoke_delta`, la relit et lit son historique Delta | 100 lignes relues, dernière opération `WRITE` |
| mongo | insère un document dans `bikeflow_smoke.smoke`, le relit, puis supprime la base | le document est retrouvé |
| airflow | appelle `/api/v2/monitor/health` et `/` sur le port 8090, puis `airflow dags list` | l'UI répond et le DAG `hello_bikeflow` est chargé (attente jusqu'à 90 s) |

Résultat par service :

- `OK` : le test est passé ;
- `KO` : le test a échoué. Les 20 dernières lignes du log sont affichées, et le chemin du log
  complet est donné ;
- `SKIP` : le conteneur n'est pas démarré (profil non lancé). Ce n'est pas une erreur.

Le code de sortie vaut 1 s'il y a au moins un `KO`, ce qui permet de l'utiliser en CI. On peut
cibler des services : `./scripts/smoke_test.sh kafka mongo`.

Le DAG `airflow/dags/hello_bikeflow.py` ne sert qu'au smoke test : deux tâches `echo`
enchaînées, sans planification (`schedule=None`). Pour vérifier qu'Airflow exécute vraiment des
tâches : `docker compose exec airflow airflow dags test hello_bikeflow`.

---

## 6. Problèmes rencontrés pendant la mise en place, et leur correction

### 1. Les versions du cours ne couvrent pas tout le projet

- **Constat** : l'image des labs (`yassern1/hadoop-spark-jupyter:1.0.3`) est un cluster Hadoop
  avec Spark 3.2.4, Python 3.8, et Kafka sous ZooKeeper, sans Delta. MongoDB est utilisé via
  Atlas, donc il n'y a pas d'image locale.
- **Correction** : reprendre telles quelles les versions disponibles (Airflow, Postgres,
  kafka-python, pymongo), et choisir le reste compatible : Spark 3.5.3 + Delta 3.2.1, Kafka 3.9.2
  en KRaft, Mongo 8.0 (voir « Pourquoi ces versions ? »).

### 2. `make up-streaming` répondait « Nothing to be done »

- **Cause** : la règle générique `up-%:` était aussi déclarée `.PHONY`. GNU Make n'applique
  jamais une règle générique à une cible *phony*, donc rien ne se lançait.
- **Correction** : des règles explicites, une par profil
  (`$(addprefix up-,$(PROFILES)): up-%: ...`).

### 3. Spark ne démarrait pas : `basedir must be absolute: ?/.ivy2/local`, puis `KerberosAuthException: invalid null input: name`

- **Cause** : le conteneur tournait avec l'UID 1000 de l'hôte, mais cet UID n'existait pas dans
  l'image (aucune ligne dans `/etc/passwd`). Java ne trouvait ni nom d'utilisateur ni dossier
  personnel (`user.home = ?`). Ivy, qui gère les dépendances de Spark, puis la connexion Hadoop
  (qui exige un nom d'utilisateur) plantaient.
- **Premier essai, abandonné** : forcer `-Duser.home=/tmp`. Ivy passait, mais Hadoop échouait
  toujours.
- **Correction** : le Dockerfile crée un vrai utilisateur `bikeflow` avec l'UID/GID de l'hôte
  (*build args* lus dans `.env`) et le conteneur tourne sous cet utilisateur. Les fichiers de
  `./data` appartiennent bien à l'utilisateur de l'hôte.

### 4. Pas de Python « hôte » utilisable

- **Constat** : le Codespace fournit Python 3.14. pandas 2.2, numpy 1.26 et PySpark 3.5 n'ont
  pas de paquet précompilé pour cette version.
- **Correction** : tout s'exécute dans l'image Spark (jobs, tests via `make test`). On n'installe
  rien sur l'hôte.

### 5. `make test` échouait sur un README manquant

- **Cause** : `contracts/README.md` n'était pas encore écrit quand le test de structure a tourné.
  Le test faisait son travail.
- **Correction** : écriture du README des contrats.

---

## 7. Erreurs probables et solutions

### Démarrage

**E1. `Fichier .env absent : lancez 'cp .env.example .env'`**, ou avec `docker compose` direct :
`required variable MONGO_ROOT_PASSWORD is missing a value: copier .env.example en .env`.
→ `cp .env.example .env`.

**E2. `docker compose up -d` ne lance rien** (« no service selected »).
→ Tous les services sont dans des profils. Utiliser `make up-<profil>` ou
`docker compose --profile <profil> up -d`.

**E3. `Bind for 0.0.0.0:9092 failed: port is already allocated`** (ou 4040, 8090, 27017).
→ Un autre conteneur occupe le port, souvent le **cluster des labs** (`cluster-master` publie 9092
et 4040) ou le conteneur du lab 7 (8090). Arrêter l'autre environnement
(`docker compose down` dans le dossier des labs, `docker ps` pour trouver le coupable), ou changer
le port dans `.env` (`KAFKA_PORT=19092`, par exemple).

**E4. `make up-...` échoue avec `container ... is unhealthy` ou un timeout.**
→ Regarder `make logs S=<service>`. Au premier lancement, Airflow prend 1 à 2 minutes (migration
de la base) : relancer simplement `make up-airflow`. Vérifier aussi la mémoire (E14).

### Permissions et fichiers

**E5. Airflow : `Permission denied: '/opt/airflow/logs/...'`.**
→ Le dossier `airflow/logs` a été créé par Docker au nom de `root` (lancement via
`docker compose` sans `make`), ou `AIRFLOW_UID` ne correspond pas à `id -u`.
Correction : `sudo chown -R $(id -u):$(id -g) airflow/logs`, vérifier `AIRFLOW_UID` dans `.env`,
puis `make up-airflow`.

**E6. Impossible de supprimer des fichiers dans `data/` (`Permission denied`).**
→ Même cause : fichiers créés au nom de `root`, ou `HOST_UID`/`HOST_GID` différents de
`id -u`/`id -g`. Correction : `sudo chown -R $(id -u):$(id -g) data`, corriger `.env`, puis
**`make build`** (l'UID est figé dans l'image) et `make up-spark`.

**E7. `scripts/smoke_test.sh: /usr/bin/env: 'bash\r': No such file or directory`.**
→ Fins de ligne Windows (CRLF) introduites par un éditeur ou par git sous Windows. Le fichier
`.gitattributes` force `LF` pour les `.sh`, le `Makefile` et le Dockerfile ; si c'est déjà
arrivé : `sed -i 's/\r$//' scripts/smoke_test.sh`.

**E8. `make smoke` : `Permission denied` sur le script.**
→ Le bit exécutable a été perdu : `chmod +x scripts/smoke_test.sh`.

### Kafka

**E9. Le producteur ne se connecte pas : `NoBrokersAvailable` ou timeouts.**
→ Mauvaise adresse selon l'endroit d'où on se connecte :
- script lancé **sur l'hôte** → `localhost:9092` ;
- script lancé **dans un conteneur** (spark, airflow) → `kafka:29092`
  (variable `KAFKA_BOOTSTRAP_SERVERS`). Dans un conteneur, `localhost` désigne le conteneur
  lui-même, pas Kafka.

Vérifier aussi que le profil `streaming` tourne (`make ps`).

**E10. Kafka redémarre en boucle avec `InconsistentClusterIdException` / `Invalid cluster.id`.**
→ `KAFKA_CLUSTER_ID` a été modifié dans `.env` alors que le volume contient déjà un cluster
formaté avec l'ancien identifiant. Soit remettre l'ancienne valeur, soit repartir de zéro
(**supprime tous les topics**) : `make down && docker volume rm bikeflow_kafka-data`.

**E11. Spark Streaming : `Failed to find data source: kafka`.**
→ Le job ne tourne pas dans l'image BikeFlow (Python de l'hôte, autre image) : seule
l'image BikeFlow contient les JAR Kafka. Lancer via `docker compose exec spark ...`. Inutile
d'ajouter `--packages`.

### MongoDB et Postgres

**E12. `Authentication failed` sur MongoDB.**
→ Les causes possibles :
- oublier `?authSource=admin` dans l'URI ;
- avoir **changé `MONGO_ROOT_PASSWORD` après le premier démarrage**. L'utilisateur root n'est créé
  qu'au premier lancement, sur un volume vide ; changer `.env` ensuite n'a aucun effet.

Soit remettre l'ancien mot de passe, soit réinitialiser (**supprime les données**) :
`make down && docker volume rm bikeflow_mongo-data`.

**E13. Airflow ne démarre plus après un changement de `POSTGRES_PASSWORD`** (`password
authentication failed`).
→ Même mécanisme que E12 : `make down && docker volume rm bikeflow_airflow-db-data`, puis
`make up-airflow`. L'historique des exécutions est perdu, pas les DAG, qui sont dans git.

### Mémoire et performances

**E14. Un conteneur s'arrête avec le code 137 / `OOMKilled`, ou le Codespace devient très lent.**
→ Mémoire insuffisante. Le profil `all` réserve jusqu'à 9,5 Go : il faut un Codespace
**4 cœurs / 16 Go** (pas 2 cœurs / 8 Go). Ne lancer que les profils utiles
(`make down` puis `make up-spark`, par exemple). Pour Spark, garder
`spark.driver.memory` ≤ 2 Go, ne pas faire `.toPandas()` / `.collect()` sur une grosse table, et
travailler sur un mois de trajets avant de passer à l'année.

**E15. `Java gateway process exited before sending its port number`.**
→ Lire les lignes **au-dessus** du traceback Python : c'est le vrai message de Java. Causes
fréquentes : PySpark lancé hors du conteneur (pas de Java sur l'hôte), mémoire insuffisante
(E14), ou image construite pour un autre UID (E6).

### Python et dépendances

**E16. `ModuleNotFoundError` alors que le paquet est dans `requirements.txt`.**
→ L'image n'a pas été reconstruite après la modification : `make build && make up-spark`.
Tout nouveau paquet doit être **figé** (`paquet==x.y.z`), sinon `make test` échoue.

**E17. `pip install -r requirements.txt` échoue sur l'hôte (compilation de pandas/numpy…).**
→ Normal : le Python de l'hôte (3.14) est trop récent pour ces versions. Ne rien installer sur
l'hôte, tout lancer dans le conteneur (voir le problème 4 en section 6).

**E18. Spark écrit ses tables au mauvais endroit (dossier `spark-warehouse/` à la racine, chemins
introuvables).**
→ Toujours utiliser des chemins absolus du conteneur sous `/opt/bikeflow/data/...` (ou
`os.environ["BIKEFLOW_DATA_DIR"]`). Ils correspondent à `./data` sur l'hôte, qui est ignoré par
git.

### Airflow

**E19. Mon DAG n'apparaît pas dans l'UI.**
→ Attendre 30 s (rafraîchissement du dossier). S'il n'apparaît toujours pas, c'est une erreur
d'import : `docker compose exec airflow airflow dags list-import-errors`. Erreurs classiques :
anciens imports Airflow 2 (`from airflow import DAG`, `airflow.operators.bash`) ; en Airflow 3,
utiliser `from airflow.sdk import DAG` et `airflow.providers.standard.operators...`. Autre cause :
importer pyspark ou pandas dans le DAG alors qu'ils ne sont pas dans l'image Airflow.

**E20. Je ne peux plus me connecter à Airflow avec l'ancien mot de passe.**
→ Le mot de passe `admin` est régénéré quand le conteneur est recréé : `make airflow-password`.

**E21. La page `localhost:4040` (Spark UI) ne répond pas.**
→ Normal si aucune SparkSession n'est active : l'UI n'existe que pendant l'exécution d'un job.

### Git

**E22. `git status` montre des fichiers de `data/`, un `.env` ou des `.parquet`.**
→ Ils ne devraient pas apparaître (`.gitignore`). Si un fichier a été ajouté par erreur :
`git rm --cached <fichier>`. **Ne jamais utiliser `git add -f`** sur des données ou un `.env`.
Si un vrai secret a été poussé, le changer immédiatement : le retirer de git ne suffit pas.

### Commande à ne pas taper par réflexe

`docker compose down -v` (et `docker volume prune`) **supprime les volumes** : topics Kafka,
base MongoDB et historique Airflow. `make down` les conserve.
