#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$ROOT/.env"
ENV_EXAMPLE="$ROOT/.env.example"
SETUP_LOG_FILE="$ROOT/logs/local-test-setup.log"
reset_db=0

fail() {
	printf '❌ %s\n' "$*" >&2
	exit 1
}

run_step() {
	local running_message="$1"
	local done_message="$2"
	shift 2

	printf '⏳ %s\n' "$running_message"
	if ("$@") >>"$SETUP_LOG_FILE" 2>&1; then
		printf '✅ %s\n' "$done_message"
		return 0
	fi

	printf '❌ %s\n' "$done_message failed" >&2
	printf '   Setup details: %s\n' "$SETUP_LOG_FILE" >&2
	tail -n 50 "$SETUP_LOG_FILE" >&2 || true
	exit 1
}

ensure_local_env() {
	if [[ -s "$ENV_FILE" ]]; then
		printf '✅ Local configuration ready\n'
		return 0
	fi

	[[ -f "$ENV_EXAMPLE" ]] || fail '.env.example is required to create the local .env file'
	cp "$ENV_EXAMPLE" "$ENV_FILE"
	printf '✅ Created .env from .env.example\n'
}

choose_database_reset() {
	case "${RESET_DB:-}" in
	1 | true | yes)
		reset_db=1
		return 0
		;;
	0 | false | no)
		return 0
		;;
	'')
		;;
	*)
		fail "Invalid RESET_DB '${RESET_DB}', expected 1 or 0"
		;;
	esac

	[[ -t 0 ]] || return 0

	local answer
	read -r -p '🗄️  Remove the local PostgreSQL volume and start empty? [y/N] ' answer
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

start_stack() {
	docker compose up -d observer
	sleep 5

	local postgres_id observer_id
	postgres_id="$(docker compose ps -q postgres)"
	observer_id="$(docker compose ps -q observer)"

	if [[ -n "$postgres_id" ]] && [[ -n "$observer_id" ]] &&
		[[ "$(docker inspect --format '{{.State.Health.Status}}' "$postgres_id")" == 'healthy' ]] &&
		[[ "$(docker inspect --format '{{.State.Running}} {{.State.Restarting}} {{.RestartCount}}' "$observer_id")" == 'true false 0' ]]; then
		return 0
	fi

	docker compose ps
	docker compose logs --no-color --tail=100
	return 1
}

command -v docker >/dev/null 2>&1 || fail 'docker is required'
docker info >/dev/null 2>&1 || fail 'docker daemon is unavailable'

cd "$ROOT"
mkdir -p "$(dirname "$SETUP_LOG_FILE")"
: >"$SETUP_LOG_FILE"

printf '\n📼 VHS+ local Docker environment\n\n'
ensure_local_env
choose_database_reset

if [[ "$reset_db" == "1" ]]; then
	run_step 'Removing the previous Docker stack and data...' 'Previous Docker data removed' docker compose down -v
else
	run_step 'Removing the previous Docker stack...' 'Existing PostgreSQL data preserved' docker compose down
fi

run_step 'Building the workspace base image...' 'Workspace base image built' docker compose build base
run_step 'Building the observer image...' 'Observer image built' docker compose build observer
run_step 'Starting the local stack...' 'Docker services started' start_stack

printf '\n🎉 VHS+ is ready\n\n'
printf '   🐘 PostgreSQL: running in Docker (detached)\n'
printf '   👁️  Observer:   running in Docker (detached)\n'
printf '\n📖 Watch observer logs:\n'
printf '   docker compose logs -f observer\n'
printf '\n🔎 Check service status:\n'
printf '   docker compose ps\n'
printf '\n🛑 Stop the local stack:\n'
printf '   docker compose down\n'
printf '\n🔧 Full setup details:\n'
printf '   cat logs/local-test-setup.log\n\n'
