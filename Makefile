# Owned by M0. Targets for paths another module owns delegate to that module's files and fail
# with a clear message until the module lands.

SHELL := /bin/bash
.DEFAULT_GOAL := help

PROFILE ?= single
STACK   ?= vectorstore

PROTO_DIR   := proto
PROTO_FILES := $(sort $(wildcard $(PROTO_DIR)/vectorstore/v1/*.proto))
GO_OUT      := $(PROTO_DIR)/gen/go
PY_OUT      := $(PROTO_DIR)/gen/python

# Python codegen uses the protoc bundled in grpcio-tools, pinned in proto/requirements-tools.txt,
# so the output does not depend on the system protoc. Go codegen uses the system protoc with the
# plugin versions pinned below.
VENV                   := .venv
PYTHON                 := $(VENV)/bin/python
VENV_STAMP             := $(VENV)/.installed
SIDECAR_STAMP          := $(VENV)/.sidecar-installed
PROTOC_GEN_GO_VERSION  := v1.36.10
PROTOC_GEN_GRPC_VERSION := v1.6.0
GOBIN                  := $(shell go env GOPATH)/bin

PROFILE_ENV := deploy/profiles/$(PROFILE)/profile.env
COMPOSE     := deploy/compose.yaml

.PHONY: help
help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

# ---------------------------------------------------------------- codegen (M0)

$(VENV_STAMP): $(PROTO_DIR)/requirements-tools.txt
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q -r $(PROTO_DIR)/requirements-tools.txt
	@touch $@

.PHONY: proto-tools
proto-tools: $(VENV_STAMP) ## Install pinned protoc plugins (Go) and grpcio-tools (Python venv)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GRPC_VERSION)

.PHONY: proto
proto: $(VENV_STAMP) ## Regenerate Go and Python stubs from proto/vectorstore/v1/
	rm -rf $(GO_OUT) $(PY_OUT)
	mkdir -p $(GO_OUT) $(PY_OUT)
	PATH="$(GOBIN):$$PATH" protoc -I $(PROTO_DIR) \
		--go_out=$(GO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(GO_OUT) --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES:$(PROTO_DIR)/%=%)
	$(PYTHON) -m grpc_tools.protoc -I $(PROTO_DIR) \
		--python_out=$(PY_OUT) --pyi_out=$(PY_OUT) --grpc_python_out=$(PY_OUT) \
		$(PROTO_FILES:$(PROTO_DIR)/%=%)
	touch $(PY_OUT)/vectorstore/__init__.py $(PY_OUT)/vectorstore/v1/__init__.py

.PHONY: proto-check
proto-check: proto ## Fail if committed stubs differ from a fresh regeneration
	@git diff --quiet --exit-code -- $(PROTO_DIR)/gen && \
	  test -z "$$(git ls-files --others --exclude-standard -- $(PROTO_DIR)/gen)" || \
	  { echo "proto/gen is stale: run 'make proto' and commit the result"; exit 1; }

# ---------------------------------------------------------------- Go

.PHONY: build
build: ## go build + go vet
	go build ./...
	go vet ./...

.PHONY: test
test: $(SIDECAR_STAMP) ## Unit tests with the race detector (fakes, plus a local sidecar process)
	go test -race ./...

.PHONY: test-py-stubs
test-py-stubs: $(VENV_STAMP) ## Check the Python stubs import
	PYTHONPATH=$(PY_OUT) $(PYTHON) -c "from vectorstore.v1 import common_pb2, shard_pb2_grpc, router_pb2_grpc, admin_pb2_grpc; print('python stubs ok')"

# ---------------------------------------------------------------- stack (M6 owns deploy/)

.PHONY: images
images: ## Build the Go, sidecar and driver images
	docker build -f deploy/Dockerfile.services -t vectorstore/go:dev .
	docker build -f sidecar/Dockerfile -t vectorstore/sidecar:dev .
	docker build -f deploy/Dockerfile.driver --build-arg GIT_SHA=$$(git rev-parse HEAD) -t vectorstore/driver:dev .

.PHONY: render
render: ## Render deploy/compose.yaml for PROFILE (SET="KEY=VAL ..." overrides profile.env keys)
	@test -f $(PROFILE_ENV) || { echo "$(PROFILE_ENV) missing: unknown profile '$(PROFILE)'"; exit 1; }
	python3 deploy/render.py $(PROFILE) $(foreach kv,$(SET),--set $(kv)) > $(COMPOSE)

.PHONY: up
up: render ## Bring up the stack: make up PROFILE=single|lan|cloud
	@if [ "$(PROFILE)" = single ]; then \
	  docker compose -f $(COMPOSE) up -d; \
	else \
	  NETWORK_DRIVER=overlay docker stack deploy -c $(COMPOSE) $(STACK); \
	fi

.PHONY: down
down: ## Tear down the stack for PROFILE (keeps volumes; make clean-volumes drops them)
	@if [ "$(PROFILE)" = single ]; then \
	  docker compose -f $(COMPOSE) down; \
	else \
	  docker stack rm $(STACK); \
	fi

.PHONY: clean-volumes
clean-volumes: ## Drop the log and checkpoint volumes (Profile S)
	docker compose -f $(COMPOSE) down -v

.PHONY: preflight
preflight: ## Node checks before lan/cloud campaigns (scripts/preflight.sh, M6)
	@test -x scripts/preflight.sh || { echo "scripts/preflight.sh missing: M6 has not landed yet"; exit 1; }
	scripts/preflight.sh

$(SIDECAR_STAMP): sidecar/requirements.txt $(VENV_STAMP)
	$(VENV)/bin/pip install -q -r sidecar/requirements.txt pytest
	@touch $@

.PHONY: sidecar-deps
sidecar-deps: $(SIDECAR_STAMP) ## Install hnswlib etc. into .venv (needs a C++ compiler)

.PHONY: sidecar-up
sidecar-up: $(SIDECAR_STAMP) ## Run the Python hnswlib sidecar alone on port 50100 (M1)
	$(PYTHON) sidecar/server.py

.PHONY: sidecar-test
sidecar-test: $(SIDECAR_STAMP) ## Python unit tests for the sidecar
	$(PYTHON) -m pytest -q sidecar/tests

.PHONY: eval-test
eval-test: $(SIDECAR_STAMP) ## Python tests for the evaluation harness (eval/)
	$(VENV)/bin/pip install -q -r eval/requirements.txt
	$(PYTHON) -m pytest -q eval/tests

.PHONY: figures
figures: $(SIDECAR_STAMP) ## Validate results/ and draw F1–F5 into paper/figures/ (M11)
	$(VENV)/bin/pip install -q -r eval/requirements.txt
	$(PYTHON) eval/plots/all.py --results results --out paper/figures

.PHONY: sidecar-image
sidecar-image: ## Build the sidecar container image
	docker build -f sidecar/Dockerfile -t vectorstore/sidecar:dev .

.PHONY: demo
demo: ## Ingest, kill a shard, show coverage, recover (scripts/demo.sh, M12)
	@test -x scripts/demo.sh || { echo "scripts/demo.sh missing: M12 has not landed yet"; exit 1; }
	scripts/demo.sh

# ---------------------------------------------------------------- gate

# Must be green before any PR. The Profile S integration step joins here once M6 provides
# deploy/compose.yaml.
.PHONY: deploy-lint
deploy-lint: ## M6 rule: no localhost, IPs, container_name or cpuset in deploy/ (comments and the 0.0.0.0 bind aside)
	@! grep -rnE 'localhost|container_name|cpuset|[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+' deploy/ \
	  | grep -vE '^[^:]+:[0-9]+:\s*(#|Rules kept|no localhost)|0\.0\.0\.0:' \
	  || { echo "deploy/ breaks the profile-agnostic rule (see above)"; exit 1; }

.PHONY: check
check: proto-check deploy-lint build test test-py-stubs sidecar-test eval-test ## Everything a PR must pass
