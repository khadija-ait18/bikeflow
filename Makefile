# BikeFlow — raccourcis Docker Compose (propriétaire : M2)
DC       := docker compose
PROFILES := streaming spark mongo airflow all
S        ?=

.DEFAULT_GOAL := help
.PHONY: help env-check dirs $(addprefix up-,$(PROFILES)) down logs ps build config smoke test airflow-password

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
	$(DC) --profile spark run --rm --no-deps spark pytest -q -p no:cacheprovider tests

airflow-password: ## Affiche le mot de passe admin généré par Airflow
	@$(DC) --profile airflow exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated; echo
