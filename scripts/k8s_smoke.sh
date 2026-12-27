#!/usr/bin/env bash
set -euo pipefail

export PATH="/Users/carlpatchett/.local/bin:/Users/carlpatchett/.orbstack/bin:/opt/homebrew/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
KIND_CLUSTER="${KIND_CLUSTER:-cairn-local}"
IMAGE_TAG="${IMAGE_TAG:-cairn:local}"
LOCAL_PORT="${LOCAL_PORT:-18080}"
KCTX="kind-${KIND_CLUSTER}"

PF_PID=""
cleanup() {
  if [[ -n "${PF_PID}" ]] && kill -0 "${PF_PID}" 2>/dev/null; then
    kill "${PF_PID}" 2>/dev/null || true
    wait "${PF_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

cd "${REPO_ROOT}"

if ! kind get clusters | grep -qx "${KIND_CLUSTER}"; then
  echo "[k8s-smoke] Creating kind cluster '${KIND_CLUSTER}'..."
  kind create cluster --name "${KIND_CLUSTER}"
else
  echo "[k8s-smoke] Reusing existing kind cluster '${KIND_CLUSTER}'..."
fi

echo "[k8s-smoke] Building ${IMAGE_TAG}..."
docker build -t "${IMAGE_TAG}" .

echo "[k8s-smoke] Loading ${IMAGE_TAG} into kind cluster '${KIND_CLUSTER}'..."
kind load docker-image "${IMAGE_TAG}" --name "${KIND_CLUSTER}"

echo "[k8s-smoke] Applying Kustomize overlay deploy/k8s/overlays/local..."
kubectl --context "${KCTX}" apply -k deploy/k8s/overlays/local

echo "[k8s-smoke] Waiting for PostgreSQL and NATS deployments..."
kubectl --context "${KCTX}" -n cairn rollout status deployment/postgres --timeout=120s
kubectl --context "${KCTX}" -n cairn rollout status deployment/nats --timeout=120s

echo "[k8s-smoke] Waiting for kb-seed Job completion..."
kubectl --context "${KCTX}" -n cairn wait --for=condition=complete job/kb-seed --timeout=180s

echo "[k8s-smoke] Waiting for cairn-api, cairn-relay, and cairn-worker deployments..."
kubectl --context "${KCTX}" -n cairn rollout status deployment/cairn-api --timeout=120s
kubectl --context "${KCTX}" -n cairn rollout status deployment/cairn-relay --timeout=120s
kubectl --context "${KCTX}" -n cairn rollout status deployment/cairn-worker --timeout=120s

echo "[k8s-smoke] Starting port-forward svc/cairn-api -> 127.0.0.1:${LOCAL_PORT}..."
kubectl --context "${KCTX}" -n cairn port-forward svc/cairn-api "${LOCAL_PORT}:8080" >/tmp/cairn-k8s-pf.log 2>&1 &
PF_PID=$!

BASE_URL="http://127.0.0.1:${LOCAL_PORT}"
for _ in $(seq 1 30); do
  if curl -fsS "${BASE_URL}/readyz" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

curl -fsS "${BASE_URL}/healthz" >/dev/null
curl -fsS "${BASE_URL}/readyz" >/dev/null
echo "[k8s-smoke] /healthz and /readyz OK."

echo "[k8s-smoke] Running end-to-end API, clustering, citation guardrail, and error contract assertions..."
python3 - "${BASE_URL}" <<'PY'
import json
import sys
import time
import urllib.error
import urllib.request
import uuid

base_url = sys.argv[1].rstrip("/")
run_id = uuid.uuid4().hex[:8]


def request_json(
    method: str,
    path: str,
    payload: dict | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], dict]:
    req_headers = {"Accept": "application/json"}
    if headers:
        req_headers.update(headers)
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        f"{base_url}{path}",
        data=data,
        headers=req_headers,
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, resp_headers, body
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        resp_headers = {k.lower(): v for k, v in exc.headers.items()}
        body = json.loads(raw) if raw else {}
        return exc.code, resp_headers, body


dup_1 = {
    "source": "alertmanager",
    "service_hint": "checkout-api",
    "title": "[FIRING] checkout-api PgBouncer connection pool exhausted (503 errors)",
    "body": (
        "Alertmanager firing for checkout-api in us-east-1: PgBouncer connection pool exhausted "
        "with SQLSTATE 53300 and cl_waiting=310 on checkout_orders after release v3.21.0. "
        "503 Service Unavailable affecting 45% of checkout requests."
    ),
    "metadata": {"alertname": "CheckoutDbPoolExhausted", "smoke_run": run_id},
}

dup_2 = {
    "source": "slack",
    "service_hint": None,
    "title": "checkout-api PgBouncer connection pool exhausted 503 on checkout_orders",
    "body": (
        "From #inc-commerce: Seeing checkout-api PgBouncer connection pool exhausted "
        "with SQLSTATE 53300 and cl_waiting=310 on checkout_orders right after release v3.21.0. "
        "503 Service Unavailable hitting 45% of checkout requests in us-east-1."
    ),
    "metadata": {"channel": "#inc-commerce", "smoke_run": run_id},
}

benign_tier1 = {
    "source": "alertmanager",
    "service_hint": "checkout-api",
    "title": "checkout-api transient healthcheck flap auto-recovered",
    "body": (
        "Single brief healthcheck flap detected on checkout-api pod us-east-1a; "
        "auto-recovered within 5 seconds with zero customer impact."
    ),
    "metadata": {"probe": "liveness", "smoke_run": run_id},
}

# Submit duplicate #1 and verify Idempotency-Key replay
idem_1 = f"smoke-{run_id}-dup-1"
status, headers, acc_1 = request_json("POST", "/v1/incidents", dup_1, {"Idempotency-Key": idem_1})
assert status == 202, f"Expected 202 for dup_1, got {status}: {acc_1}"
assert headers.get("location") == f"/v1/incidents/{acc_1['id']}", headers

status_replay, _, acc_1_replay = request_json(
    "POST", "/v1/incidents", dup_1, {"Idempotency-Key": idem_1}
)
assert status_replay == 202, f"Expected 202 on replay, got {status_replay}"
assert acc_1_replay["id"] == acc_1["id"], "Idempotency-Key replay returned a different incident ID"

# Poll dup_1 first so cluster exists deterministically before dup_2 is triaged
def wait_triaged(incident_id: str, timeout_s: float = 60.0) -> dict:
    deadline = time.monotonic() + timeout_s
    last_detail: dict = {}
    while time.monotonic() < deadline:
        code, _, detail = request_json("GET", f"/v1/incidents/{incident_id}")
        assert code == 200, f"GET /v1/incidents/{incident_id} returned {code}: {detail}"
        last_detail = detail
        if detail["incident"]["status"] == "TRIAGED":
            return detail
        assert detail["incident"]["status"] not in ("FAILED", "NEEDS_HUMAN_REVIEW"), (
            f"Unexpected terminal status for {incident_id}: {detail}"
        )
        time.sleep(0.5)
    raise AssertionError(f"Timed out waiting for {incident_id} to reach TRIAGED: {last_detail}")


detail_1 = wait_triaged(acc_1["id"])

# Submit duplicate #2 and benign Tier-1 incident
idem_2 = f"smoke-{run_id}-dup-2"
status, _, acc_2 = request_json("POST", "/v1/incidents", dup_2, {"Idempotency-Key": idem_2})
assert status == 202, f"Expected 202 for dup_2, got {status}: {acc_2}"

idem_3 = f"smoke-{run_id}-tier1"
status, _, acc_3 = request_json("POST", "/v1/incidents", benign_tier1, {"Idempotency-Key": idem_3})
assert status == 202, f"Expected 202 for benign_tier1, got {status}: {acc_3}"

detail_2 = wait_triaged(acc_2["id"])
detail_3 = wait_triaged(acc_3["id"])

# Verify citations and guardrails on duplicate incidents
for label, detail in (("dup_1", detail_1), ("dup_2", detail_2)):
    verdict = detail["triage_verdict"]
    citations = detail["citations"]
    assert verdict is not None, f"{label} missing triage_verdict"
    assert verdict["guardrail_passed"] is True, f"{label} guardrail did not pass: {verdict}"
    assert verdict["unverified_claims"] == [], f"{label} had unverified claims: {verdict}"
    assert len(citations) >= 1, f"{label} expected >=1 verified citation, got 0"
    assert verdict["primary_service"] == "checkout-api", f"{label} wrong service: {verdict}"

cluster_1 = detail_1["incident"]["cluster_id"]
cluster_2 = detail_2["incident"]["cluster_id"]
assert cluster_1 is not None and cluster_1 == cluster_2, (
    f"Expected duplicate incidents in same cluster, got {cluster_1} vs {cluster_2}"
)

# Verify cluster count == 2 via GET /v1/clusters
status, _, clusters_page = request_json("GET", "/v1/clusters?limit=25")
assert status == 200, f"GET /v1/clusters returned {status}: {clusters_page}"
matching_clusters = [c for c in clusters_page["items"] if c["id"] == cluster_1]
assert len(matching_clusters) == 1, f"Cluster {cluster_1} not found in /v1/clusters"
assert matching_clusters[0]["incident_count"] == 2, (
    f"Expected duplicate cluster incident_count == 2, got {matching_clusters[0]}"
)

# Verify benign Tier-1 incident
verdict_3 = detail_3["triage_verdict"]
assert verdict_3 is not None, "benign_tier1 missing triage_verdict"
assert verdict_3["routing_tier"] == "tier1_fast", f"Expected tier1_fast, got {verdict_3}"
assert verdict_3["severity"] == "SEV-4", f"Expected SEV-4, got {verdict_3}"
assert verdict_3["guardrail_passed"] is True, f"benign_tier1 guardrail failed: {verdict_3}"
assert len(detail_3["citations"]) >= 1, "benign_tier1 expected >=1 verified citation"

# Verify 400 application/problem+json on invalid cursor
err_status, err_headers, err_body = request_json("GET", "/v1/incidents?cursor=not-a-valid-cursor")
assert err_status == 400, f"Expected 400 on invalid cursor, got {err_status}: {err_body}"
assert "application/problem+json" in err_headers.get("content-type", ""), (
    f"Expected application/problem+json, got {err_headers}"
)
assert err_body.get("status") == 400, f"ProblemDetails missing status=400: {err_body}"

print(
    f"[k8s-smoke] PASS: dup_1={acc_1['id']} dup_2={acc_2['id']} "
    f"cluster={cluster_1} (incident_count=2), tier1={acc_3['id']} (SEV-4/tier1_fast), "
    f"invalid cursor -> 400 application/problem+json."
)
PY
