SHELL := /bin/bash
export PATH := /Users/carlpatchett/.local/bin:/Users/carlpatchett/.orbstack/bin:/opt/homebrew/bin:$(PATH)

KIND_CLUSTER ?= cairn-local
IMAGE_TAG ?= cairn:local

.PHONY: install lint typecheck test eval demo k8s-up k8s-smoke k8s-down

install:
	uv sync --frozen

lint:
	uv run --no-sync ruff check src tests

typecheck:
	uv run --no-sync mypy --strict src tests

test:
	docker compose up -d --wait postgres nats
	uv run --no-sync pytest

eval:
	docker compose up -d --wait postgres
	uv run --no-sync cairn-eval

demo:
	docker compose --profile app up -d --build
	@echo ""
	@echo "Cairn local stack is running:"
	@echo "  API / OpenAPI docs: http://127.0.0.1:8000/docs"
	@echo "  API readiness:      http://127.0.0.1:8000/readyz"
	@echo "  Relay readiness:    http://127.0.0.1:8081/readyz"
	@echo "  Worker readiness:   http://127.0.0.1:8082/readyz"
	@echo "  Optional Jaeger UI: docker compose --profile app --profile observability up -d (http://127.0.0.1:16686)"

k8s-up:
	@if ! kind get clusters | grep -qx "$(KIND_CLUSTER)"; then \
		kind create cluster --name "$(KIND_CLUSTER)"; \
	fi
	docker build -t "$(IMAGE_TAG)" .
	kind load docker-image "$(IMAGE_TAG)" --name "$(KIND_CLUSTER)"
	kubectl --context "kind-$(KIND_CLUSTER)" apply -k deploy/k8s/overlays/local
	kubectl --context "kind-$(KIND_CLUSTER)" -n cairn rollout status deployment/postgres --timeout=120s
	kubectl --context "kind-$(KIND_CLUSTER)" -n cairn rollout status deployment/nats --timeout=120s
	kubectl --context "kind-$(KIND_CLUSTER)" -n cairn wait --for=condition=complete job/kb-seed --timeout=180s
	kubectl --context "kind-$(KIND_CLUSTER)" -n cairn rollout status deployment/cairn-api --timeout=120s
	kubectl --context "kind-$(KIND_CLUSTER)" -n cairn rollout status deployment/cairn-relay --timeout=120s
	kubectl --context "kind-$(KIND_CLUSTER)" -n cairn rollout status deployment/cairn-worker --timeout=120s

k8s-smoke:
	./scripts/k8s_smoke.sh

k8s-down:
	@if kind get clusters | grep -qx "$(KIND_CLUSTER)"; then \
		kind delete cluster --name "$(KIND_CLUSTER)"; \
	else \
		echo "kind cluster $(KIND_CLUSTER) not present; nothing to delete."; \
	fi
