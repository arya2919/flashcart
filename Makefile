COMPOSE_PROJECT_NAME ?= flashcart
COMPOSE_FILE         := infra/docker-compose.yml
ENV_FILE             := .env
COMPOSE              := docker compose -p $(COMPOSE_PROJECT_NAME) --env-file $(ENV_FILE) -f $(COMPOSE_FILE)

IMAGE_PREFIX         ?= flashcart
IMAGE_TAG            ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo 0.0.1-dev)
IMAGE_PLATFORM       ?= linux/arm64
SERVICES             := api-gateway catalog-service search-service cart-service inventory-service order-service payment-service

.PHONY: up up-obs down-obs up-kibana down reset logs ps check-env images image frontend-image kind-up kind-down k8s-seed k8s-verify

check-env:
	@if [ ! -f "$(ENV_FILE)" ]; then \
		echo "Error: $(ENV_FILE) not found. Run: cp .env.example .env"; \
		exit 1; \
	fi

up: check-env
	$(COMPOSE) up -d --wait

up-obs: check-env
	$(COMPOSE) --profile observability up -d --wait prometheus jaeger grafana

down-obs: check-env
	$(COMPOSE) --profile observability stop prometheus jaeger grafana

up-kibana: check-env
	$(COMPOSE) --profile observability up -d --wait

down: check-env
	$(COMPOSE) --profile observability down

reset: check-env
	@echo "WARNING: This will stop all containers and PERMANENTLY DELETE all Docker volumes (postgres_data, kafka_data, elasticsearch_data)."
	@printf "Type 'yes' to confirm: "; \
	read ans; \
	if [ "$$ans" = "yes" ]; then \
		$(COMPOSE) --profile observability down -v; \
	else \
		echo "Reset cancelled."; \
		exit 1; \
	fi

logs: check-env
	$(COMPOSE) --profile observability logs -f --tail=100

ps: check-env
	$(COMPOSE) --profile observability ps

images:
	@for svc in $(SERVICES); do \
		echo "=== Building $(IMAGE_PREFIX)/$$svc:$(IMAGE_TAG) ($(IMAGE_PLATFORM)) ==="; \
		DOCKER_BUILDKIT=1 docker build --platform $(IMAGE_PLATFORM) \
			-t $(IMAGE_PREFIX)/$$svc:$(IMAGE_TAG) \
			-f $$svc/Dockerfile .; \
	done

image:
	@if [ -z "$(SERVICE)" ]; then \
		echo "Usage: make image SERVICE=<service-name> [IMAGE_TAG=...]"; \
		exit 1; \
	fi
	DOCKER_BUILDKIT=1 docker build --platform $(IMAGE_PLATFORM) \
		-t $(IMAGE_PREFIX)/$(SERVICE):$(IMAGE_TAG) \
		-f $(SERVICE)/Dockerfile .

frontend-image:
	DOCKER_BUILDKIT=1 docker build --platform $(IMAGE_PLATFORM) \
		-t $(IMAGE_PREFIX)/frontend:$(IMAGE_TAG) \
		-f frontend/Dockerfile frontend

kind-up:
	IMAGE_TAG=$(IMAGE_TAG) deploy/k8s/scripts/kind-up.sh

kind-down:
	deploy/k8s/scripts/kind-down.sh

k8s-seed:
	deploy/k8s/scripts/seed-fixtures.sh

k8s-verify:
	deploy/k8s/scripts/verify-k8s.sh
