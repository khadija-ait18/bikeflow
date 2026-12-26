# BikeFlow — raccourcis Docker Compose (propriétaire : M2)
DC       := docker compose
PROFILES := streaming spark mongo airflow all
S        ?=
MONTH    ?=
RETAIN_HOURS ?= 168
FORCE    ?=
TESTS    ?= tests
SPARK_RUN := $(DC) --profile spark run --rm --no-deps spark

.DEFAULT_GOAL := help
.PHONY: help env-check dirs $(addprefix up-,$(PROFILES)) down logs ps build config smoke test bronze silver vacuum station-mapping month-check airflow-password

help: ## Affiche cette aide
	@echo "Cibles :"
	@grep -E '^[a-zA-Z_%-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-18s %s\n", $$1, $$2}'
	@echo "  make up-<profil>      profils : $(PROFILES)"

env-check:
	@test -f .env || { echo "Fichier .env absent : lancez 'cp .env.example .env'"; exit 1; }

dirs:
	@mkdir -p data/tmp airflow/logs

# make up-streaming | up-spark | up-mongo | up-airflow | up-all : démarre le profil et attend les healthchecks
$(addprefix up-,$(PROFILES)): up-%: env-check dirs
	$(DC) --profile $* up -d --build --wait --wait-timeout 300

down: ## Arrête tous les conteneurs (les volumes sont conservés)
	$(DC) --profile all down --remove-orphans

logs: ## Suit les logs (tous, ou un service : make logs S=kafka)
	$(DC) --profile all logs -f --tail=100 $(S)

ps: ## État des conteneurs
	$(DC) --profile all ps

build: env-check ## Reconstruit l'image Spark commune
	$(DC) --profile spark build

config: env-check ## Valide le docker-compose (profil all)
	$(DC) --profile all config --quiet && echo "docker-compose.yml valide"

smoke: env-check ## Smoke test des services démarrés (OK / KO / SKIP)
	./scripts/smoke_test.sh

test: env-check dirs ## Lance pytest dans l'image Spark (même environnement que les jobs)
	$(DC) --profile spark run --rm --no-deps spark pytest -q -p no:cacheprovider $(TESTS)

month-check:
	@echo "$(MONTH)" | grep -Eq '^20[0-9]{2}(0[1-9]|1[0-2])$$' || { echo "Préciser le mois : MONTH=AAAAMM (ex. MONTH=202611)"; exit 1; }

bronze: env-check dirs month-check ## Charge un mois en Bronze (make bronze MONTH=202611)
	$(SPARK_RUN) python -m lakehouse.bronze.ingest_trips --month $(MONTH)

silver: env-check dirs month-check ## Construit silver.trips pour un mois (make silver MONTH=202611)
	$(SPARK_RUN) python -m lakehouse.silver.build_trips --month $(MONTH)

station-mapping: env-check dirs month-check ## Régénère les tables des stations, versionnée et locale (make station-mapping MONTH=202611)
	$(SPARK_RUN) python scripts/make_station_mapping.py --month $(MONTH)

vacuum: env-check dirs ## Purge les anciennes versions Delta (make vacuum RETAIN_HOURS=168)
	$(SPARK_RUN) python -m lakehouse.vacuum --retain-hours "$(RETAIN_HOURS)" $(if $(filter 1,$(FORCE)),--force)

airflow-password: ## Affiche le mot de passe admin généré par Airflow
	@$(DC) --profile airflow exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated; echo
