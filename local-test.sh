#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OBSERVER_ENTRY="$ROOT/apps/observer/dist/main.js"
OBSERVER_PID_FILE="$ROOT/logs/local-test-observer.pid"
DATABASE_URL="postgres://vhs:vhs@localhost:55432/vhs_plus"
observer_pid=''
reset_db=0

fail() {
    printf 'ERROR: %s\n' "$*" >&2
    exit 1
}

stop_observer() {
    [[ -f "$OBSERVER_PID_FILE" ]] || return

    local pid
    pid="$(<"$OBSERVER_PID_FILE")"
    rm -f "$OBSERVER_PID_FILE"

    [[ "$pid" =~ ^[0-9]+$ ]] || return
    kill -0 "$pid" >/dev/null 2>&1 || return

    local command_line
    command_line="$(ps -p "$pid" -o args= 2>/dev/null || true)"
    [[ "$command_line" == *"$OBSERVER_ENTRY"* ]] || return

    printf 'Stopping observer (PID %s)\n' "$pid"
    kill -TERM "$pid"
    for _ in {1..50}; do
        kill -0 "$pid" >/dev/null 2>&1 || return
        sleep 1
    done

    printf 'Observer did not stop within 50 seconds, forcing shutdown\n' >&2
    kill -KILL "$pid"
}

cleanup() {
    local status=$?
    if [[ -n "$observer_pid" ]] && kill -0 "$observer_pid" >/dev/null 2>&1; then
        kill -TERM "$observer_pid" >/dev/null 2>&1 || true
        wait "$observer_pid" >/dev/null 2>&1 || true
    fi
    rm -f "$OBSERVER_PID_FILE"
    exit "$status"
}

choose_database_reset() {
    case "${RESET_DB:-}" in
        1 | true | yes)
            reset_db=1
            return
            ;;
        0 | false | no)
            return
            ;;
        '')
            ;;
        *)
            fail "Invalid RESET_DB '${RESET_DB}', expected 1 or 0"
            ;;
    esac

    [[ -t 0 ]] || return

    local answer
    read -r -p 'Remove the local Postgres volume and start with an empty database? [y/N] ' answer
    case "${answer,,}" in
        y | yes)
            reset_db=1
            ;;
        '' | n | no)
            ;;
        *)
            fail "Invalid answer '${answer}', expected yes or no"
            ;;
    esac
}

wait_for_postgres() {
    printf 'Waiting for Postgres readiness\n'
    for _ in {1..60}; do
        if docker compose exec -T postgres pg_isready -U vhs -d vhs_plus >/dev/null 2>&1; then
            return
        fi
        sleep 1
    done

    docker compose ps postgres >&2 || true
    docker compose logs --tail=100 postgres >&2 || true
    fail 'Postgres did not become ready'
}

command -v docker >/dev/null 2>&1 || fail 'docker is required'
command -v node >/dev/null 2>&1 || fail 'node is required'
command -v pnpm >/dev/null 2>&1 || fail 'pnpm is required'
docker info >/dev/null 2>&1 || fail 'docker daemon is unavailable'

mkdir -p "$(dirname "$OBSERVER_PID_FILE")"
choose_database_reset
stop_observer

if [[ "$reset_db" == "1" ]]; then
    printf 'Stopping local Postgres and removing its volume\n'
    docker compose down -v
else
    printf 'Stopping local Postgres and preserving its volume\n'
    docker compose down
fi

printf 'Building observer and workspace dependencies\n'
pnpm exec turbo run build --filter=@vhs-plus/observer...

printf 'Starting local Postgres\n'
docker compose up -d postgres
wait_for_postgres

printf 'Applying local database migrations\n'
DATABASE_URL="$DATABASE_URL" pnpm db:migrate

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'Starting observer, press Ctrl-C to stop\n'
DATABASE_URL="$DATABASE_URL" node --env-file-if-exists="$ROOT/.env" "$OBSERVER_ENTRY" &
observer_pid=$!
printf '%s\n' "$observer_pid" > "$OBSERVER_PID_FILE"
wait "$observer_pid"
