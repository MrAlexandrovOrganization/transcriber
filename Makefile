# Read only non-secret selectors; never source/evaluate the whole .env.
# Use unquoted assignments, or a Make/environment override.
ENV_FILE ?= .env
MONITORING_DATA_DIR ?= $(HOME)/.monitoring
export MONITORING_DATA_DIR
TRANSCRIBER_ROLE ?= $(or $(shell sed -n 's/^TRANSCRIBER_ROLE=//p' $(ENV_FILE) 2>/dev/null),server)
WORKER_GPU_RUNTIME ?= $(or $(shell sed -n 's/^WORKER_GPU_RUNTIME=//p' $(ENV_FILE) 2>/dev/null),nvidia)
WORKER_AUTODEPLOY ?= $(or $(shell sed -n 's/^WORKER_AUTODEPLOY=//p' $(ENV_FILE) 2>/dev/null),0)
WORKER_REGISTRY ?= ghcr.io/mralexandrovorganization/transcriber
export WORKER_REGISTRY
IMAGE_REPOSITORY ?= ghcr.io/mralexandrovorganization/transcriber
export IMAGE_REPOSITORY
WORKER_RELEASE_FILE ?= .worker-release.env
WORKER_RELEASE_ENV = $(if $(wildcard $(WORKER_RELEASE_FILE)),--env-file "$(WORKER_RELEASE_FILE)")
# Reject obsolete SSH configurations instead of silently changing transport.
WORKER_TRANSPORT ?= $(or $(shell sed -n 's/^WORKER_TRANSPORT=//p' $(ENV_FILE) 2>/dev/null),tls)
WORKER_TLS_ENABLED ?= $(shell sed -n 's/^WORKER_TLS_ENABLED=//p' $(ENV_FILE) 2>/dev/null)
ifneq ($(filter-out server workers router,$(strip $(TRANSCRIBER_ROLE))),)
$(error TRANSCRIBER_ROLE must be an unquoted server, workers or router)
endif
ifneq ($(filter-out tls,$(strip $(WORKER_TRANSPORT))),)
$(error SSH worker transport was removed; use TLS)
endif
ifneq ($(filter-out 0 1,$(strip $(WORKER_TLS_ENABLED))),)
$(error WORKER_TLS_ENABLED must be an unquoted 0 or 1)
endif
WORKER_TAILNET ?= $(or $(shell sed -n 's/^WORKER_TAILNET=//p' $(ENV_FILE) 2>/dev/null),0)
ifneq ($(filter-out 0 1,$(strip $(WORKER_TAILNET))),)
$(error WORKER_TAILNET must be 0 or 1)
endif
QUEUE_BACKEND ?= $(or $(shell sed -n 's/^QUEUE_BACKEND=//p' $(ENV_FILE) 2>/dev/null),postgres)
ifneq ($(filter-out postgres rabbitmq,$(strip $(QUEUE_BACKEND))),)
$(error QUEUE_BACKEND must be postgres or rabbitmq)
endif
ifneq ($(filter-out nvidia wsl-direct,$(strip $(WORKER_GPU_RUNTIME))),)
$(error WORKER_GPU_RUNTIME must be an unquoted nvidia or wsl-direct)
endif
# Keep paths, default project name and volumes anchored to the checkout root.
ifeq ($(strip $(TRANSCRIBER_ROLE)),router)
COMPOSE_FILES = -f compose/router.yml
IMAGE_COMPOSE_FILES = compose/router.yml
WORKER_RELEASE_ENV =
else
COMPOSE_FILES = -f compose/server.yml
IMAGE_COMPOSE_FILES = compose/server.yml
ifeq ($(strip $(TRANSCRIBER_ROLE)),workers)
COMPOSE_FILES = -f compose/workers.yml
IMAGE_COMPOSE_FILES = compose/workers.yml
ifeq ($(strip $(WORKER_GPU_RUNTIME)),wsl-direct)
COMPOSE_FILES += -f compose/workers.wsl-gpu.yml
IMAGE_COMPOSE_FILES += compose/workers.wsl-gpu.yml
endif
ifeq ($(strip $(WORKER_AUTODEPLOY)),1)
COMPOSE_FILES += -f compose/workers.autodeploy.yml
IMAGE_COMPOSE_FILES += compose/workers.autodeploy.yml
else
WORKER_RELEASE_ENV =
endif
else
ifeq ($(strip $(WORKER_TLS_ENABLED)),1)
COMPOSE_FILES += -f compose/worker-tls.yml
IMAGE_COMPOSE_FILES += compose/worker-tls.yml
endif
endif
SERVER_OVERLAY ?= $(shell sed -n 's/^SERVER_OVERLAY=//p' $(ENV_FILE) 2>/dev/null)
ifneq ($(strip $(SERVER_OVERLAY)),)
COMPOSE_FILES += -f $(SERVER_OVERLAY)
IMAGE_COMPOSE_FILES += $(SERVER_OVERLAY)
endif
ifeq ($(strip $(QUEUE_BACKEND)),rabbitmq)
ifeq ($(strip $(TRANSCRIBER_ROLE)),workers)
COMPOSE_FILES += -f compose/workers.rabbitmq.yml
IMAGE_COMPOSE_FILES += compose/workers.rabbitmq.yml
else
COMPOSE_FILES += -f compose/rabbitmq.yml
IMAGE_COMPOSE_FILES += compose/rabbitmq.yml
endif
endif
ifeq ($(strip $(TRANSCRIBER_ROLE)):$(strip $(WORKER_TAILNET)),workers:1)
COMPOSE_FILES += -f compose/workers.tailnet.yml
IMAGE_COMPOSE_FILES += compose/workers.tailnet.yml
endif
COORDINATOR_TAILNET ?= $(or $(shell sed -n 's/^COORDINATOR_TAILNET=//p' $(ENV_FILE) 2>/dev/null),0)
ifeq ($(strip $(TRANSCRIBER_ROLE)):$(strip $(COORDINATOR_TAILNET)),server:1)
COMPOSE_FILES += -f compose/coordinator.yml
IMAGE_COMPOSE_FILES += compose/coordinator.yml
endif
endif
export IMAGE_COMPOSE_FILES
export IMAGE_RUNTIME_ENV_FILE := $(ENV_FILE)
DOCKER_COMPOSE = docker compose --project-directory "$(CURDIR)" $(WORKER_RELEASE_ENV) $(if $(wildcard $(ENV_FILE)),--env-file "$(ENV_FILE)") $(COMPOSE_FILES)
# Timestamped attestations change local image IDs even for a cached build,
# causing an unnecessary Compose restart on every make up.
BUILDX_NO_DEFAULT_ATTESTATIONS ?= 1
export BUILDX_NO_DEFAULT_ATTESTATIONS
include makefiles/versions.mk

.PHONY: install
install:
	poetry install

install-poetry:
	python -m pip install poetry==$(POETRY_VERSION)

# Validate proto (buf must be installed: brew install bufbuild/buf/buf).
.PHONY: proto-lint
proto-lint:
	buf lint proto

# Regenerate Python gRPC stubs from proto/whisper.proto.
# proto/whisper.proto is the canonical source — edit it here, then run make proto.
.PHONY: proto
proto: proto-lint
	poetry run python -m grpc_tools.protoc \
		-I . \
		--python_out=. \
		--grpc_python_out=. \
		--pyi_out=. \
		proto/whisper.proto

.PHONY: up
up:
ifeq ($(strip $(TRANSCRIBER_ROLE)),router)
	$(MAKE) router-up
else
ifeq ($(strip $(TRANSCRIBER_ROLE)):$(strip $(WORKER_AUTODEPLOY)),workers:1)
	$(MAKE) worker-release
endif
	$(MAKE) up-selected
endif

up-selected: config-check
ifeq ($(strip $(TRANSCRIBER_ROLE)):$(strip $(WORKER_AUTODEPLOY)),workers:1)
	$(DOCKER_COMPOSE) stop worker-updater
endif
ifeq ($(strip $(TRANSCRIBER_ROLE)),workers)
	$(DOCKER_COMPOSE) up -d --build --remove-orphans --wait --wait-timeout 180
else
	$(DOCKER_COMPOSE) up -d --build --remove-orphans
	$(MAKE) monitoring-install
endif
ifeq ($(strip $(TRANSCRIBER_ROLE)),workers)
	@set -e; for service in worker-cpu worker-gpu; do \
		if ! $(DOCKER_COMPOSE) config --services | grep -qx "$$service"; then \
			$(DOCKER_COMPOSE) --profile '*' rm --stop --force "$$service"; \
		fi; \
	done
endif

.PHONY: down
down:
ifeq ($(strip $(TRANSCRIBER_ROLE)),workers)
ifeq ($(strip $(WORKER_AUTODEPLOY)),1)
	$(DOCKER_COMPOSE) stop worker-updater
endif
	$(DOCKER_COMPOSE) --profile '*' down
else
	$(DOCKER_COMPOSE) down
endif

.PHONY: logs
logs:
	$(DOCKER_COMPOSE) logs -f

.PHONY: deploy
ifeq ($(strip $(TRANSCRIBER_ROLE)),server)
deploy: image-deploy
else ifeq ($(strip $(TRANSCRIBER_ROLE)),router)
deploy: router-up
else
deploy: up
endif

.PHONY: router-up router-check
router-up: config-check
	@test '$(TRANSCRIBER_ROLE)' = router
	chmod 0644 deploy/router.cfg
	$(DOCKER_COMPOSE) up -d --no-build --wait --wait-timeout 60 router
router-check:
	sh -n deploy/coordinator-tailnet.sh
	sh -n deploy/coordinator-link-watchdog.sh
	docker run --rm --network none -e COORDINATOR_ADDRESS=127.0.0.1 -i --entrypoint sh haproxy:$(HAPROXY_VERSION) -c 'cat > /tmp/router.cfg; haproxy -c -f /tmp/router.cfg' < deploy/router.cfg

.PHONY: test-router-docker
test-router-docker:
	python3 scripts/smoke_router.py

.PHONY: ci-deploy-coordinator
ci-deploy-coordinator:
	python3 scripts/coordinator_deploy.py

.PHONY: coordinator-tailnet-up
coordinator-tailnet-up: config-check
	@test '$(TRANSCRIBER_ROLE):$(COORDINATOR_TAILNET)' = server:1
	$(DOCKER_COMPOSE) up -d --no-deps --wait --wait-timeout 90 coordinator-tailnet

.PHONY: restart
restart:
	$(DOCKER_COMPOSE) restart

ps:
	$(DOCKER_COMPOSE) ps -a

.PHONY: format
format:
	poetry run ruff check whisper tests scripts --fix
	poetry run ruff format whisper tests scripts
	buf format -w proto

.PHONY: clean
clean:
	find . -type f -name '*.pyc' -delete
	find . -type d -name '__pycache__' -exec rm -rf {} +

.PHONY: versions build
versions:
	@$(foreach v,$(VERSION_VARS),printf '%s=%s\n' '$(v)' '$($(v))';)
build:
	$(DOCKER_COMPOSE) build

compose-build: build

# CI publishes this exact server image; the VM only pulls and activates its digest.
.PHONY: image-build image-publish image-deploy image-activate image-compose
image-build:
	python3 scripts/images.py build

image-publish:
	python3 scripts/images.py publish

image-deploy:
ifeq ($(strip $(TRANSCRIBER_ROLE)):$(strip $(QUEUE_BACKEND)),server:rabbitmq)
	$(DOCKER_COMPOSE) pull rabbitmq
endif
	python3 scripts/images.py deploy

image-activate:
	$(IMAGE_COMPOSE) up -d --no-build --pull never --remove-orphans --wait --wait-timeout 240
	$(MAKE) monitoring-install

image-compose:
	python3 scripts/images.py compose
export IMAGE_ARGS

build-workers:
	$(MAKE) ENV_FILE=.env.wsl.example TRANSCRIBER_ROLE=workers build

# Generated Python files are ignored; generation never fetches a sibling repo.
proto-gen: proto

PROTO_BREAKING_AGAINST ?= .git\#ref=$(shell git rev-parse HEAD^),subdir=proto
proto-check:
	buf format --diff --exit-code proto
	buf build proto -o /dev/null
	buf lint proto
	buf breaking proto --against '$(PROTO_BREAKING_AGAINST)'

test:
	poetry run python -m unittest discover -s tests -v

test-integration:
	@test -n "$(TRANSCRIBER_TEST_DATABASE_URL)" || (echo 'Set TRANSCRIBER_TEST_DATABASE_URL to an isolated test database'; exit 1)
	poetry run python -m unittest discover -s tests -p test_worker_api.py -v

test-db-up:
	docker run --rm -d --name transcriber-ci-test-db --label purpose=transcriber-ci-test-db \
		-e POSTGRES_USER=pilot -e POSTGRES_PASSWORD=synthetic-ci-password -e POSTGRES_DB=transcriber_pilot \
		-p 127.0.0.1:55439:5432 --tmpfs /var/lib/postgresql/data:rw postgres:$(POSTGRES_VERSION)
	@for attempt in $$(seq 1 30); do \
		docker exec transcriber-ci-test-db pg_isready -h 127.0.0.1 -U pilot -d transcriber_pilot >/dev/null 2>&1 && exit 0; \
		sleep 1; \
	done; exit 1

test-db-down:
	@if [ "$$(docker inspect --format '{{ index .Config.Labels "purpose" }}' transcriber-ci-test-db 2>/dev/null)" = 'transcriber-ci-test-db' ]; then \
		docker stop transcriber-ci-test-db; \
	fi

test-rabbit-up:
	docker run -d --name transcriber-ci-test-rabbitmq --label purpose=transcriber-ci-test-rabbitmq \
		--memory=512m --cpus=1 -e RABBITMQ_DEFAULT_USER=pilot \
		-e RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS='+S 2:2 +SDcpu 1 +SDio 1' \
		-e RABBITMQ_CTL_ERL_ARGS='+S 1:1 +SDcpu 1 +SDio 1' \
		-e RABBITMQ_DEFAULT_PASS=synthetic-rabbit-password-for-isolated-tests \
		-e RABBITMQ_DEFAULT_VHOST=transcriber_pilot \
		-p 127.0.0.1:56739:5672 rabbitmq:$(RABBITMQ_VERSION)
	@ready=0; for attempt in $$(seq 1 45); do \
		docker exec --user rabbitmq transcriber-ci-test-rabbitmq test -s /var/lib/rabbitmq/.erlang.cookie >/dev/null 2>&1 && \
		docker exec --user rabbitmq transcriber-ci-test-rabbitmq rabbitmq-diagnostics -q check_running >/dev/null 2>&1 && { ready=1; break; }; \
		[ "$$(docker inspect --format '{{.State.Running}}' transcriber-ci-test-rabbitmq)" = true ] || break; \
		sleep 1; \
	done; if [ "$$ready" != 1 ]; then docker logs --tail 80 transcriber-ci-test-rabbitmq; exit 1; fi
	docker exec --user rabbitmq transcriber-ci-test-rabbitmq rabbitmqctl set_policy -p transcriber_pilot test-retry \
		'^transcriber\..*\.retry$$' '{"dead-letter-strategy":"at-least-once","overflow":"reject-publish"}' --apply-to quorum_queues
	python3 scripts/test_rabbit_config.py

test-rabbit-down:
	@if [ "$$(docker inspect --format '{{ index .Config.Labels "purpose" }}' transcriber-ci-test-rabbitmq 2>/dev/null)" = 'transcriber-ci-test-rabbitmq' ]; then \
		docker rm -f -v transcriber-ci-test-rabbitmq; \
	fi

test-broker:
	@test -n "$(TRANSCRIBER_TEST_DATABASE_URL)" -a -n "$(TRANSCRIBER_TEST_RABBITMQ_FILE)" || (echo 'Set isolated PostgreSQL and RabbitMQ test configuration'; exit 1)
	poetry run python -m unittest discover -s tests -p test_broker.py -v

.PHONY: test-rabbit-up test-rabbit-down test-broker

test-broker-tls-docker:
	poetry run python -m scripts.smoke_broker_tls

.PHONY: test-broker-tls-docker

rabbit-reconcile:
	@test '$(TRANSCRIBER_ROLE):$(QUEUE_BACKEND)' = server:rabbitmq || (echo 'Requires server RabbitMQ mode'; exit 1)
	$(DOCKER_COMPOSE) exec -T whisper-ingress python -m whisper.reconcile

.PHONY: rabbit-reconcile

config-check:
	$(DOCKER_COMPOSE) config --quiet
ifeq ($(strip $(TRANSCRIBER_ROLE)),workers)
	$(DOCKER_COMPOSE) config --format json | python3 scripts/validate_workers.py
else
	$(DOCKER_COMPOSE) config --format json | python3 scripts/validate_server.py
endif

config-check-examples:
	$(MAKE) ENV_FILE=.env.router.example config-check
	$(MAKE) ENV_FILE=.env.coordinator.example config-check
	$(MAKE) ENV_FILE=.env.wsl.example WORKER_GPU_RUNTIME=wsl-direct config-check
	$(MAKE) ENV_FILE=.env.mac.example TRANSCRIBER_ROLE=workers config-check
	$(MAKE) ENV_FILE=.env.wsl.example TRANSCRIBER_ROLE=workers config-check
	$(MAKE) ENV_FILE=.env.server.example TRANSCRIBER_ROLE=server WORKER_TLS_ENABLED=1 config-check
	$(MAKE) ENV_FILE=.env.server.example QUEUE_BACKEND=rabbitmq RABBITMQ_CONFIG_DIR=/synthetic/rabbitmq/server RABBITMQ_PUBLISHER_DIR=/synthetic/rabbitmq/publisher config-check
	$(MAKE) ENV_FILE=.env.wsl.example WORKER_GPU_RUNTIME=wsl-direct QUEUE_BACKEND=rabbitmq CPU_RABBITMQ_DIR=/synthetic/rabbitmq/cpu GPU_RABBITMQ_DIR=/synthetic/rabbitmq/gpu config-check
	$(MAKE) ENV_FILE=.env.mac.example QUEUE_BACKEND=rabbitmq CPU_RABBITMQ_DIR=/synthetic/rabbitmq/mac config-check
	$(MAKE) ENV_FILE=.env.wsl.example QUEUE_BACKEND=rabbitmq CPU_RABBITMQ_DIR=/synthetic/rabbitmq/cpu GPU_RABBITMQ_DIR=/synthetic/rabbitmq/gpu config-check

	$(MAKE) ENV_FILE=.env.wsl.example WORKER_GPU_RUNTIME=wsl-direct QUEUE_BACKEND=rabbitmq WORKER_TAILNET=1 CPU_RABBITMQ_DIR=/synthetic/rabbitmq/cpu GPU_RABBITMQ_DIR=/synthetic/rabbitmq/gpu WORKER_TAILNET_HOSTNAME=synthetic-workers HEADSCALE_LOGIN_SERVER=https://headscale.example.com HEADSCALE_AUTHKEY_PATH=/synthetic/headscale.key config-check

check: proto-gen proto-check config-check config-check-examples monitoring-check forwarder-check router-check
	poetry run ruff check whisper tests scripts
	poetry run ruff format --check whisper tests scripts
	$(MAKE) test

run:
	poetry run python -m whisper.main

migrate:
	poetry run python -m whisper.migrate

run-remote-worker: proto-gen
	poetry run python -m whisper.remote_worker

# Fully isolated synthetic experiment; no existing stack or database is used.
pilot: proto-gen
	@test -n "$(PILOT_AUDIO_FILE)" || (echo 'Set PILOT_AUDIO_FILE to synthetic speech audio'; exit 1)
	poetry run python scripts/pilot_worker.py --audio '$(PILOT_AUDIO_FILE)'

ci-versions:
	@printf 'python=%s\npoetry=%s\nbuf=%s\npostgres=%s\nbuildx=%s\n' '$(PYTHON_VERSION)' '$(POETRY_VERSION)' '$(BUF_VERSION)' '$(POSTGRES_VERSION)' '$(BUILDX_VERSION)'

.PHONY: compose-build build-workers config-check-examples ps install-poetry proto-gen proto-check test test-integration test-db-up test-db-down config-check check run migrate run-remote-worker pilot ci-versions

# CI and local bootstrap use the same publishing/resolution code.
SOURCE_REVISION ?= $(shell git rev-parse HEAD)
export SOURCE_REVISION
worker-release:
	python3 scripts/worker_release.py resolve

publish-workers:
	python3 scripts/worker_release.py publish --arch $(PUBLISH_ARCH)

promote-workers:
	python3 scripts/worker_release.py promote

.PHONY: up-selected worker-release publish-workers promote-workers

test-updater-docker:
	python3 scripts/smoke_updater.py
	SMOKE_NETWORK=shared python3 scripts/smoke_updater.py
	SMOKE_NETWORK=shared SMOKE_ENTRYPOINT=wrapper python3 scripts/smoke_updater.py

.PHONY: test-updater-docker

# Update only the bootstrap controller, preserving running inference containers.
up-updater: config-check
	@test '$(TRANSCRIBER_ROLE):$(WORKER_AUTODEPLOY)' = workers:1 || (echo 'Requires WORKER_AUTODEPLOY=1 in worker mode'; exit 1)
	$(DOCKER_COMPOSE) up -d --build --no-deps --wait --wait-timeout 180 worker-updater

.PHONY: up-updater

# Real TLS/HTTP2 proxy check; synthetic data, no production queue or credentials.
test-worker-tls-docker:
	poetry run python -m scripts.smoke_worker_tls

restart-worker-api:
	@test '$(TRANSCRIBER_ROLE)' = server || (echo 'Requires server role'; exit 1)
	$(DOCKER_COMPOSE) up -d --no-deps --force-recreate --wait --wait-timeout 240 whisper-ingress

.PHONY: test-worker-tls-docker restart-worker-api

dashboards:
	python3 scripts/render_dashboards.py

monitoring-check:
	python3 scripts/render_dashboards.py --check
	python3 scripts/render_dashboards.py --rules | docker run --rm -i --entrypoint promtool prom/prometheus:$(PROMETHEUS_CHECK_VERSION) check rules /dev/stdin

monitoring-install:
	@test '$(TRANSCRIBER_ROLE)' = server || (echo 'Requires server role'; exit 1)
	python3 scripts/install_monitoring.py

.PHONY: dashboards monitoring-check monitoring-install

include makefiles/ci-deploy.mk

# Compatibility for clients that still run on the original server.
FORWARDER_COMPOSE = docker compose --project-directory "$(CURDIR)" -p transcriber-forwarder -f compose/forwarder.yml
.PHONY: forwarder-up forwarder-down forwarder-check
forwarder-up:
	$(FORWARDER_COMPOSE) up -d --no-build --wait --wait-timeout 60
forwarder-down:
	$(FORWARDER_COMPOSE) down
forwarder-check:
	$(FORWARDER_COMPOSE) config --quiet

include makefiles/observability.mk
