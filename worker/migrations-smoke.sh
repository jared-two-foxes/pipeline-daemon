#!/bin/sh
# Exercise the worker entrypoint without starting Delivery or using host credentials.
set -eu
image=${1:-linear-ticket-worker}
work=$(mktemp -d)
network="migration-test-${work##*.}"
db=""
cleanup() {
    if [ -n "$db" ]; then docker rm -fv "$db" >/dev/null; fi
    docker network rm "$network" >/dev/null
    rm -rf "$work"
}
docker network create --internal "$network" >/dev/null
trap cleanup EXIT
export POSTGRES_PASSWORD="$(openssl rand -hex 16)"
db=$(docker run -d --network "$network" --network-alias postgres -e POSTGRES_PASSWORD -e POSTGRES_DB=ordna_test postgres:16)
timeout 60 sh -c 'until docker exec "$1" pg_isready -h 127.0.0.1 >/dev/null; do sleep 1; done' sh "$db"
password=$(openssl rand -hex 16)
docker exec -i "$db" psql -X -v ON_ERROR_STOP=1 -U postgres <<SQL
CREATE ROLE pipeline_worker LOGIN CREATEDB PASSWORD '$password';
ALTER DATABASE ordna_test OWNER TO pipeline_worker;
SQL
export DATABASE_URL="postgresql://pipeline_worker:$password@postgres:5432/ordna_test"
git init -q -b fixture "$work/repo"
git -C "$work/repo" -c user.name=Test -c user.email=test@example.org -c commit.gpgsign=false commit --allow-empty -qm fixture
echo '{"repository":"test/example","base":"main","ticket":"TEST-1","branch":"fixture","baseline":"unused"}' > "$work/job.json"
# Force a controlled stop on the first staged read after entering planning.
mkdir "$work/operator-answer.md"
dir="$work/repo/migrations"
mkdir "$dir"
if [ -n "${2:-}" ]; then
    cp "$2"/*.sql "$dir/"
else
    echo 'CREATE TABLE tenants (id bigint);' > "$dir/1_baseline.sql"
fi
run_worker() {
    spec=$(printf '{"provider":"sqlx","directory":"migrations","timeout_seconds":%s}' "$1")
    if docker run --rm \
        -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/job/repo \
        --network "$network" -e DATABASE_URL -v "$work:/job:ro" "$image" worker design implementation '{}' "$spec" >"$work/log" 2>&1; then
        exit 1
    fi
    cat "$work/log"
}
run_worker 120
grep -q 'pipeline-checkpoint database ready' "$work/log"
grep -q 'pipeline-stage "planning"' "$work/log"
docker exec "$db" psql -X -v ON_ERROR_STOP=1 -U postgres -d ordna_test -c 'SELECT count(*) FROM tenants; SELECT count(*) FROM _sqlx_migrations WHERE success;'
echo 'SELECT * FROM nonexistent_relation;' > "$dir/99999999999999_failure.sql"
run_worker 120
grep -q 'PostgreSQL migration failed' "$work/log"
if grep -q planning "$work/log"; then exit 1; fi
echo 'SELECT pg_sleep(10);' > "$dir/99999999999999_failure.sql"
run_worker 1
grep -q 'PostgreSQL migration timed out' "$work/log"
if grep -q planning "$work/log"; then exit 1; fi
