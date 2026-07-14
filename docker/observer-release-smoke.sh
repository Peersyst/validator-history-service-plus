#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_ID="$$-$(date +%s)"
BASE_IMAGE="vhs-plus-base-smoke:${RUN_ID}"
RELEASE_IMAGE="vhs-plus-observer-smoke:${RUN_ID}"
NETWORK="vhs-plus-observer-smoke-${RUN_ID}"
POSTGRES_CONTAINER="vhs-plus-postgres-smoke-${RUN_ID}"
OBSERVER_CONTAINER="vhs-plus-observer-smoke-${RUN_ID}"

fail() {
    printf 'ERROR: %s\n' "$*" >&2
    exit 1
}

cleanup() {
    status=$?
    if [[ "$status" != "0" ]] && docker inspect "$OBSERVER_CONTAINER" >/dev/null 2>&1; then
        docker logs "$OBSERVER_CONTAINER" >&2 || true
    fi
    docker rm -f "$OBSERVER_CONTAINER" "$POSTGRES_CONTAINER" >/dev/null 2>&1 || true
    docker network rm "$NETWORK" >/dev/null 2>&1 || true
    docker image rm -f "$RELEASE_IMAGE" "$BASE_IMAGE" >/dev/null 2>&1 || true
    exit "$status"
}
trap cleanup EXIT

command -v docker >/dev/null 2>&1 || fail 'docker is required'
docker info >/dev/null 2>&1 || fail 'docker daemon is unavailable'

build_secret=()
if [[ -n "${TURBO_TOKEN:-}" ]]; then
    build_secret=(--secret id=turbo_token,env=TURBO_TOKEN)
fi

DOCKER_BUILDKIT=1 docker build \
    "${build_secret[@]}" \
    --file "$ROOT/docker/base.Dockerfile" \
    --tag "$BASE_IMAGE" \
    "$ROOT"

DOCKER_BUILDKIT=1 docker build \
    "${build_secret[@]}" \
    --build-arg "BASE_IMAGE=$BASE_IMAGE" \
    --file "$ROOT/docker/observer.Dockerfile" \
    --tag "$RELEASE_IMAGE" \
    "$ROOT"

docker network create "$NETWORK" >/dev/null

docker run --detach \
    --name "$POSTGRES_CONTAINER" \
    --network "$NETWORK" \
    --env POSTGRES_USER=vhs \
    --env POSTGRES_PASSWORD=vhs \
    --env POSTGRES_DB=vhs_plus \
    postgres:16-alpine >/dev/null

postgres_ready=0
for _ in {1..60}; do
    if docker exec "$POSTGRES_CONTAINER" pg_isready --username vhs --dbname vhs_plus >/dev/null 2>&1; then
        postgres_ready=1
        break
    fi
    sleep 1
done
[[ "$postgres_ready" == "1" ]] || fail 'temporary PostgreSQL did not become ready'

DATABASE_URL="postgres://vhs:vhs@${POSTGRES_CONTAINER}:5432/vhs_plus"
docker run --rm \
    --network "$NETWORK" \
    --env "DATABASE_URL=$DATABASE_URL" \
    "$BASE_IMAGE" \
    pnpm db:migrate

docker run --detach \
    --name "$OBSERVER_CONTAINER" \
    --network "$NETWORK" \
    --env NODE_ENV=test \
    --env LOG_LEVEL=error \
    --env "DATABASE_URL=$DATABASE_URL" \
    --env POSTGRES_SSL_MODE=disable \
    --env NETWORK=release-smoke \
    --env VERSION=release-smoke \
    --env CRAWL_SEEDS=127.0.0.1:51235 \
    --env 'UNL_PUBLISHERS=[]' \
    --env MANIFEST_RPC_URLS=http://127.0.0.1:1 \
    --env LEDGER_BACKFILL_RPC_URLS=http://127.0.0.1:2,http://127.0.0.1:3 \
    "$RELEASE_IMAGE" >/dev/null

docker run --rm \
    --network "$NETWORK" \
    "$BASE_IMAGE" \
    node --input-type=module --eval "
        for (let attempt = 0; attempt < 30; attempt += 1) {
            try {
                const response = await fetch('http://$OBSERVER_CONTAINER:8080/healthz');
                const body = await response.json();
                if (response.status === 200 && body.status === 'ok' && body.version === 'release-smoke') {
                    process.exit(0);
                }
            } catch {}
            await new Promise((resolve) => setTimeout(resolve, 1000));
        }
        process.exit(1);
    " || fail 'release observer did not pass its health check'

printf 'Observer release image passed the health smoke test.\n'
