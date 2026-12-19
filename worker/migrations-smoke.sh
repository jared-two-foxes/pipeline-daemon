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
baseline=$(git -C "$work/repo" rev-parse HEAD)
cat > "$work/job.json" <<EOF
{"repository":"test/example","base":"main","ticket":"TEST-1","requirements":"Smoke test","branch":"fixture","baseline":"$baseline"}
EOF
# Stop at the first feature lookup before launching the agent.
echo 'throw new Error("smoke stop")' > "$work/stop.mjs"
dir="$work/repo/migrations"
mkdir "$dir"
if [ -n "${2:-}" ]; then
    cp "$2"/*.sql "$dir/"
else
    echo 'CREATE TABLE tenants (id bigint);' > "$dir/1_baseline.sql"
fi
run_worker() {
    spec=$(printf '{"provider":"sqlx","directory":"migrations","timeout_seconds":%s}' "$1")
    if docker run -i --rm \
        -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/job/repo \
        --network "$network" -e DATABASE_URL -v "$work:/job" \
        -v "$work/stop.mjs:/opt/delivery/verification.mjs:ro" "$image" invoke >"$work/log" 2>&1 <<EOF
{
    "version":"1","dispatch_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "workspace":{"repository":"test/example","base":"main"},
    "environment":{"tools":{},"migrations":$spec},
    "policy":{"timeout_seconds":3600},
    "workload":{"delivery_pipeline":{
        "input":{"source":"linear","ticket":"TEST-1","requirements":"Smoke test","decisions":{"pending":[],"nonce":""}},
        "design_model":"design","implementation_model":"implementation",
        "branch":"fixture","baseline":"$baseline"
    }}
}
EOF
    then
        exit 1
    fi
    cat "$work/log"
}
run_worker 120
grep -q '^pipeline-event .*"observation":{"checkpoint":"database_ready"}' "$work/log"
grep -q '^pipeline-event .*"observation":{"stage":"planning"}' "$work/log"
docker exec "$db" psql -X -v ON_ERROR_STOP=1 -U postgres -d ordna_test -c 'SELECT count(*) FROM tenants; SELECT count(*) FROM _sqlx_migrations WHERE success;'
echo 'SELECT * FROM nonexistent_relation;' > "$dir/99999999999999_failure.sql"
run_worker 120
grep -q 'PostgreSQL migration failed' "$work/log"
if grep -q planning "$work/log"; then exit 1; fi
echo 'SELECT pg_sleep(10);' > "$dir/99999999999999_failure.sql"
run_worker 1
grep -q 'PostgreSQL migration timed out' "$work/log"
if grep -q planning "$work/log"; then exit 1; fi
