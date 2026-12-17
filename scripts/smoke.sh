#!/usr/bin/env bash
# Isolated, disposable Compose project. Never point this at an existing stack.
set -euo pipefail
cd "$(dirname "$0")/.."
export PORT=${SMOKE_PORT:-18080}
unset RELEASE_ID SCHEDULER_POLICY
base="http://127.0.0.1:$PORT/api/v1"
stack="gpu-smoke-$(uuidgen | tr '[:upper:]' '[:lower:]')"
dc() { docker compose -p "$stack" "$@"; }
cleanup() {
  if [[ $? != 0 ]]; then dc logs --tail=50; fi
  dc down --volumes --remove-orphans
}
trap cleanup EXIT

dc up --build --wait --scale worker=2
if [[ ${BROWSER_TEST:-0} == 1 ]]; then
  (cd e2e && BASE_URL="http://127.0.0.1:$PORT" npx playwright test --workers=1)
fi
snapshot() { curl -fsS "$base/snapshot"; }
generation=$(snapshot | jq -er .generation)
post() {
  curl -sS --fail-with-body -H 'Content-Type: application/json' \
    -H "X-Cluster-Generation: $generation" -H "Idempotency-Key: $1" \
    -d "$3" "$base/$2"
}
await_result() {
  local result=$1
  if jq -e 'has("task")' <<<"$result" >/dev/null; then echo "$result"; return; fi
  local id
  id=$(jq -er .id <<<"$result")
  for _ in {1..100}; do
    result=$(curl -fsS "$base/operations/$id")
    case $(jq -r .state <<<"$result") in
      APPLIED) jq -e .result.body <<<"$result"; return ;;
      REJECTED) echo "$result" >&2; return 1 ;;
    esac
    sleep 0.1
  done
  echo "operation $id timed out" >&2; return 1
}
submit() { await_result "$(post "$(uuidgen)" tasks "{\"name\":\"$1\",\"gpus\":$2}")"; }
a=$(submit train 4 | jq -er '.task | select(.node=="node-a") | .id')
submit infer 2 | jq -e '.task.node=="node-b"'
submit preview 1 | jq -e '.task.status=="QUEUED"'
for _ in 1 2; do
  await_result "$(post "$(uuidgen)" "tasks/$a/complete" '{}')" | jq -e '.task.status=="COMPLETED"'
done
snapshot | jq -e '(.tasks[] | select(.name=="preview") | .node=="node-a") and ([.nodes[].slots[] | select(.taskId!=null)] | length==3)'

dc stop worker
key=$(uuidgen)
body='{"name":"offline","gpus":1,"durationSeconds":2}'
pending=$(post "$key" tasks "$body")
jq -e '.state=="PENDING"' <<<"$pending"
post "$key" tasks "$body" | jq -e --arg id "$(jq -r .id <<<"$pending")" '.id==$id'
dc start worker
await_result "$pending" | jq -e '.task.status=="RUNNING"'
for _ in {1..100}; do
  if snapshot | jq -e '[.tasks[] | select(.name=="offline") | .status]==["COMPLETED"]' >/dev/null; then break; fi
  sleep 0.1
done
snapshot | jq -e '[.tasks[] | select(.name=="offline") | .status]==["COMPLETED"]'
dc run --rm --no-deps -e RELEASE_ID="$(uuidgen)" -e SCHEDULER_POLICY=strict-best configure
snapshot | jq -e '.policy=="strict-best"'
