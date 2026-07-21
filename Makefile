CLUSTER := auspex
TOOLS   := go docker kind kubectl helm kubectl-argo-rollouts gh

ARGO_ROLLOUTS_CHART := 2.43.12
OTEL_DEMO_CHART     := 0.43.1
GATEWAY_API         := v1.6.3
LINKERD             := edge-26.12.2
LINKERD_SHA256      := acf1901328946fef851cf5862fa6222538edc27f349a0d8caaebf97a7c7c9212
L5D                 := bin/linkerd

.PHONY: click tools-check up cluster-up cluster-down helm-repos stack-up linkerd-cli mesh-up rollouts-up stack-status db-up db-down db-psql build test run hook replicas-up replicas-down replicas-ps replicas-logs chaos-kill chaos-pause

tools-check:
	@for t in $(TOOLS); do \
	  if command -v $$t >/dev/null 2>&1; then printf "  ok       %s\n" $$t; \
	  else printf "  MISSING  %s\n" $$t; fi; \
	done
	@docker info >/dev/null 2>&1 && echo "  ok       docker daemon running" || echo "  MISSING  docker daemon (start OrbStack / Docker Desktop)"

# Everything from scratch, in order.
up: cluster-up stack-up mesh-up rollouts-up

cluster-up:
	kind create cluster --config deploy/kind/cluster.yaml
	kubectl cluster-info --context kind-$(CLUSTER)

cluster-down:
	kind delete cluster --name $(CLUSTER)

helm-repos:
	helm repo add argo https://argoproj.github.io/argo-helm >/dev/null
	helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null
	helm repo update >/dev/null

# Argo Rollouts (+ Gateway API plugin) and the OTel Demo (minimal, with its own
# Prometheus/Grafana/Jaeger).
stack-up: helm-repos
	helm upgrade --install argo-rollouts argo/argo-rollouts --version $(ARGO_ROLLOUTS_CHART) \
	  -n argo-rollouts --create-namespace -f deploy/helm-values/argo-rollouts.yaml --wait --timeout 5m
	helm upgrade --install otel open-telemetry/opentelemetry-demo --version $(OTEL_DEMO_CHART) \
	  -n otel-demo --create-namespace -f deploy/helm-values/otel-demo.yaml --wait --timeout 15m
	@echo "shop http://localhost:8080  grafana /grafana  jaeger /jaeger/ui  prometheus http://localhost:9090"

# Pinned Linkerd CLI in bin/ (open-source Linkerd only ships edge builds).
linkerd-cli:
	@mkdir -p bin
	@if [ "$$($(L5D) version --client --short 2>/dev/null)" != "$(LINKERD)" ]; then \
	  curl -sSfL -o $(L5D) https://github.com/linkerd/linkerd2/releases/download/$(LINKERD)/linkerd2-cli-$(LINKERD)-darwin-arm64 && \
	  echo "$(LINKERD_SHA256)  $(L5D)" | shasum -a 256 -c && chmod +x $(L5D); fi

# Gateway API CRDs + Linkerd control plane.
mesh-up: linkerd-cli
	kubectl apply --server-side -f https://github.com/kubernetes-sigs/gateway-api/releases/download/$(GATEWAY_API)/standard-install.yaml
	$(L5D) install --crds | kubectl apply -f -
	$(L5D) install | kubectl apply -f -
	$(L5D) check

# Mesh the shop (native sidecars, so init containers like wait-for-kafka can
# reach the network) and make product-catalog a canary Rollout.
rollouts-up:
	kubectl annotate ns otel-demo linkerd.io/inject=enabled config.alpha.linkerd.io/proxy-enable-native-sidecar=true --overwrite
	kubectl rollout restart deploy,ds -n otel-demo
	kubectl rollout status deploy -n otel-demo --timeout=10m
	kubectl apply -f deploy/rollouts/ -f deploy/grafana/
	kubectl argo rollouts status product-catalog -n otel-demo --timeout 5m

stack-status:
	@kubectl get pods -n argo-rollouts
	@kubectl get pods -n otel-demo
	@kubectl argo rollouts list rollouts -n otel-demo
	@docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' $(CLUSTER)-control-plane

COMPOSE  := docker compose -f deploy/compose.yaml
TEST_DB  := postgres://auspex:auspex@localhost:5432/auspex_test?sslmode=disable

# Postgres for Auspex (Docker, outside the cluster).
db-up:
	$(COMPOSE) up -d --wait postgres

db-down:
	$(COMPOSE) down

db-psql:
	$(COMPOSE) exec postgres psql -U auspex -d auspex

build:
	go build -o bin/auspex ./cmd/auspex

# Unit + integration tests. -p 1: integration tests share the auspex_test database.
test: db-up
	TEST_DATABASE_URL='$(TEST_DB)' go test -p 1 -count=1 ./...

# Run one replica locally with settings from .env.
run: db-up
	set -a && . ./.env && set +a && go run ./cmd/auspex

# Three Auspex replicas in Docker (week 5). They reach the cluster through the
# kind network, using a kubeconfig that points at auspex-control-plane:6443.
deploy/kind/kubeconfig.internal:
	kind get kubeconfig --internal --name auspex > $@
	chmod 600 $@

replicas-up: db-up deploy/kind/kubeconfig.internal
	$(COMPOSE) --profile replicas up -d --build auspex-1 auspex-2 auspex-3

replicas-down:
	$(COMPOSE) --profile replicas stop auspex-1 auspex-2 auspex-3

replicas-ps:
	$(COMPOSE) --profile replicas ps

replicas-logs:
	$(COMPOSE) --profile replicas logs -f auspex-1 auspex-2 auspex-3

# Crash / freeze the replica that owns the newest watch (WATCH= to pick one).
chaos-kill:
	chaos/owner.sh kill $(WATCH)

chaos-pause:
	chaos/owner.sh pause $(WATCH)

# Send a signed test deploy webhook: make hook SERVICE=product-catalog PR=42 [FLAG=productCatalogFailure]
SERVICE ?= product-catalog
PR      ?= 0
FLAG    ?=
hook:
	set -a && . ./.env && set +a && go run ./cmd/fakehook -service $(SERVICE) -pr $(PR) -flag "$(FLAG)"

# Send a signed Slack button click (no Slack needed): make click WATCH=9 DECISION=rollback [USER=U123]
DECISION ?= rollback
USER_ID  ?= U_LOCAL
click:
	set -a && . ./.env && set +a && go run ./cmd/fakeclick -watch $(WATCH) -decision $(DECISION) -user $(USER_ID)
