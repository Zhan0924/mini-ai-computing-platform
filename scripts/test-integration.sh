#!/usr/bin/env bash
# Only creates and destroys its own project and throwaway platform_test database.
set -euo pipefail
cd "$(dirname "$0")/.."
id=$(node -p 'crypto.randomUUID()')
QA_OUT=$(mktemp -d "${TMPDIR:-/tmp}/miniqa.XXXXXXXX")
export QA_OUT COMPOSE_PROJECT_NAME="miniqa-$id" PORT=0
export COMPOSE_FILE="$PWD/compose.yaml" COMPOSE_DISABLE_ENV_FILE=1
unset SCHEDULER_POLICY RELEASE_ID COMPOSE_ENV_FILES COMPOSE_PATH_SEPARATOR
printf 'Evidence: %s\n' "$QA_OUT"
pg="$COMPOSE_PROJECT_NAME-testdb"
replica="$COMPOSE_PROJECT_NAME-api-b"
cleanup() {
  local status=$?
  set +e
  docker compose logs --no-color >"$QA_OUT/compose.log" 2>&1
  if [[ ! -s "$QA_OUT/api-b.log" ]]; then docker logs "$replica" >"$QA_OUT/api-b.log" 2>&1; fi
  docker rm -f "$replica" "$pg" >/dev/null 2>&1
  docker compose down --volumes --remove-orphans --rmi local >"$QA_OUT/down.log" 2>&1 || { cat "$QA_OUT/down.log"; status=1; }
  echo "Evidence: $QA_OUT"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
ruby -ryaml -e '
  j = YAML.load_file("docs/gpu-job.yaml")
  s = j.fetch("spec")
  c = s.dig("template","spec","containers")
  abort "K8S-01: invalid GPU Job" unless j["apiVersion"] == "batch/v1" && j["kind"] == "Job" &&
    j.dig("metadata","name") == "gpu-task-42-a1" && s["parallelism"] == 1 && s["completions"] == 1 &&
    c.size == 1 && c[0]["command"] == %w[nvidia-smi -L] && c[0].dig("resources","limits","nvidia.com/gpu") == 2
'
if [[ ! -d e2e/node_modules/@playwright/test ]]; then (cd e2e && npm ci); fi
if [[ -z ${QA_BROWSER:-} ]]; then (cd e2e && npx playwright install chromium --only-shell); fi
# If the local default address pool is exhausted, choose a free /27 explicitly.
if [[ -n ${QA_SUBNET:-} ]]; then
  python3 - "$QA_SUBNET" >"$QA_OUT/networks.json" <<'PY'
import ipaddress, json, sys
net = ipaddress.IPv4Network(sys.argv[1])
if net.prefixlen != 27 or not net.is_private:
    sys.exit('QA_SUBNET must be an unused private /27')
print(json.dumps({'networks': {k: {'ipam': {'config': [{'subnet': str(s)}]}}
                                for k, s in zip(['private', 'edge'], net.subnets())}}))
PY
  export COMPOSE_FILE="$PWD/compose.yaml:$QA_OUT/networks.json"
fi
docker run -d --rm --name "$pg" -p 127.0.0.1::5432 -e POSTGRES_DB=platform_test \
  -e POSTGRES_HOST_AUTH_METHOD=trust postgres:17-alpine >/dev/null
QA_DATABASE_URL="postgres://postgres@$(docker port "$pg" 5432/tcp)/platform_test?sslmode=disable"
export QA_DATABASE_URL
docker compose up --build --wait --scale worker=2 >"$QA_OUT/up.log" 2>&1 || { tail -40 "$QA_OUT/up.log"; exit 1; }
PORT=$(docker compose port api 8080 | awk -F: '{print $NF}')
export BASE_URL="http://127.0.0.1:$PORT"
TEST_DATABASE_URL="$QA_DATABASE_URL" go test -race -count=1 -tags integration -v ./... >"$QA_OUT/go.log" 2>&1 || { tail -60 "$QA_OUT/go.log"; exit 1; }
(cd e2e && npx playwright test --workers=1 --output="$QA_OUT/playwright")
docker compose run --name "$replica" -d --no-deps -p 127.0.0.1::8080 api >/dev/null
export QA_PEER="http://$(docker port "$replica" 8080/tcp)"
curl --retry 10 --retry-delay 1 --retry-connrefused -fsS "$QA_PEER/readyz"
node tests/integration/run.mjs
docker logs "$replica" >"$QA_OUT/api-b.log" 2>&1
docker rm -f "$replica" >/dev/null
bash tests/recovery/run.sh
printf 'PASS: Go + PostgreSQL, browser, API, scheduling, concurrent and recovery scenarios\n'
