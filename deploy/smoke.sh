#!/usr/bin/env bash
# Test a locally built control image with a private throwaway queue and no real worker.
set -euo pipefail
cd "$(dirname "$0")/.."
PIPELINE_ROOT=$(mktemp -d)
export PIPELINE_ROOT
export COMPOSE_PROJECT_NAME="pipeline-smoke-$$"
DOCKER_GID=$(stat -Lc '%g' /var/run/docker.sock)
export PIPELINE_IMAGE=pipeline-control WORKER_IMAGE=pipeline-control PIPELINE_VERSION=local
PIPELINE_API_TOKEN=$(openssl rand -hex 32)
export DOCKER_GID PIPELINE_API_TOKEN
export PIPELINE_API_TARGETS=example/repo@main DAEMON_ENV_FILE=./deploy/daemon.env.example
export PIPELINE_SITE=http://localhost PIPELINE_LISTEN=127.0.0.1 HTTP_PORT=0 HTTPS_PORT=0
compose() { docker compose --env-file /dev/null "$@"; }
cleanup() {
  compose down --volumes --timeout 10
  rm -rf -- "$PIPELINE_ROOT"
}
trap cleanup EXIT
mkdir "$PIPELINE_ROOT"/{jobs,queue}
# Only this test's private 0700 parent is accessible from the host.
chmod 777 "$PIPELINE_ROOT"/{jobs,queue}
compose config -q
compose up -d --wait --wait-timeout 100
compose exec -T daemon sh -ec 'test -S /var/run/docker.sock; test -w "$TICKET_WORKER_STATE"; test -z "${PIPELINE_API_TOKEN:-}"'
compose exec -T api sh -ec 'test ! -e /var/run/docker.sock; test -z "${GH_TOKEN:-}${IMPLEMENTATION_MODEL:-}"'
# The host engine resolves the daemon's absolute bind source.
compose exec -T daemon sh -ec '
  echo shared > "$TICKET_WORKER_STATE/probe"
  docker run --rm --network none --read-only --cap-drop ALL --user 10001:10001 \
    --mount "type=bind,src=$TICKET_WORKER_STATE,dst=/job" "$TICKET_WORKER_IMAGE" \
    sh -ec "grep -qx shared /job/probe && touch /job/reply"
  test -f "$TICKET_WORKER_STATE/reply"
'
# No job can be dispatched while testing HTTP submission.
compose stop daemon
url="http://$(compose port gateway 80)/v1/jobs"
request() { curl --noproxy "*" --max-time 10 -sS -H 'Host: localhost' "$@"; }
auth="Authorization: Bearer $PIPELINE_API_TOKEN"
status=$(request -o /dev/null -w '%{http_code}' "$url")
echo "Unauthenticated gateway response: $status"
if [ "$status" != 401 ]; then request -i "$url"; compose logs gateway; exit 1; fi
request -f -H "$auth" -H 'Content-Type: application/json' \
  -d '{"repository":"example/repo","base":"main","ticket":"SA-733"}' "$url" | grep -q '"queued"'
compose up -d --wait --no-deps --force-recreate api
request -f -H "$auth" "$url/1" | grep -q 'SA-733'
compose exec -T api pipeline-daemon status 1 | grep -q 'SA-733'
