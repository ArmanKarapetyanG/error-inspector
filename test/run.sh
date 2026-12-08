#!/usr/bin/env bash
set -euo pipefail

root_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root_dir"
run_dir=$(mktemp -d "${TMPDIR:-/tmp}/inspector-isolation.XXXXXX")
project="inspector-isolation-$(date +%s)-$$"
app_pid=''
infra_started=false

compose() {
  docker compose -p "$project" -f "$root_dir/deployments/docker-compose/isolation.yaml" "$@"
}

stop_app() {
  if [[ -z "$app_pid" ]]; then
    return 0
  fi
  if kill -0 "$app_pid" 2>/dev/null; then
    kill -TERM "$app_pid" || return 1
    local deadline=$((SECONDS + 60))
    while kill -0 "$app_pid" 2>/dev/null; do
      if (( SECONDS >= deadline )); then
        printf 'Inspector did not stop within 60 seconds.\n' >&2
        kill -KILL "$app_pid" || return 1
        wait "$app_pid" || true # SIGKILL is already reported as a cleanup failure.
        return 1
      fi
      sleep 0.1
    done
  fi
  wait "$app_pid"
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if ! stop_app; then
    printf 'Inspector shutdown failed.\n' >&2
    if (( status == 0 )); then status=1; fi
  fi
  if [[ "$infra_started" == true ]]; then
    if ! compose logs --no-color >"$run_dir/infra.log" 2>&1; then
      printf 'Could not collect isolation infrastructure logs.\n' >&2
      if (( status == 0 )); then status=1; fi
    fi
    if ! compose down -v --remove-orphans; then
      printf 'Could not remove isolation project %s.\n' "$project" >&2
      if (( status == 0 )); then status=1; fi
    fi
  fi
  if (( status == 0 )); then
    rm -rf -- "$run_dir"
  else
    printf 'Isolation logs retained in %s\n' "$run_dir" >&2
  fi
  exit "$status"
}

wait_for_app() {
  local deadline=$((SECONDS + 60))
  until curl --fail --silent --max-time 1 http://127.0.0.1:29201/ready >/dev/null; do
    if ! kill -0 "$app_pid" 2>/dev/null; then
      printf 'Inspector exited before readiness; see %s/inspector.log\n' "$run_dir" >&2
      return 1
    fi
    if (( SECONDS >= deadline )); then
      printf 'Inspector readiness timed out; see %s/inspector.log\n' "$run_dir" >&2
      return 1
    fi
    sleep 0.2
  done
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Application overrides from a developer shell must not redirect the isolated stand.
while IFS= read -r name; do
  case "$name" in
    POSTGRES_*|MIGRATOR_*|KAFKA_*|HTTP_*|DIAG_*|WORKERS_*|AUTH_*|TRACE_*|RUNTIME_*|UI_*|APP_NAME|ENV|LOG_MODE|LOG_LEVEL)
      unset "$name"
      ;;
  esac
done < <(compgen -e)
export CONFIG_PATH="$root_dir/config/isolation.yaml"
export MIGRATOR_CONFIG_PATH="$CONFIG_PATH"
export POSTGRES_HOST_PRIMARY="${INSPECTOR_TEST_GATEWAY:-127.0.0.1}"
export MIGRATOR_POSTGRES_HOST_PRIMARY="$POSTGRES_HOST_PRIMARY"
export KAFKA_HOSTS="$POSTGRES_HOST_PRIMARY:29092"

go build -o "$run_dir/inspector" ./cmd/inspector
go build -o "$run_dir/migrator" ./cmd/migrator
infra_started=true
compose up -d --wait --wait-timeout 120 postgres kafka
compose run --rm kafka-init </dev/null
"$run_dir/migrator" >"$run_dir/migrator.log" 2>&1
"$run_dir/inspector" >"$run_dir/inspector.log" 2>&1 &
app_pid=$!
wait_for_app
go test -tags integration -count=1 -parallel=12 -timeout=4m -v "$@" ./test 2>&1 | tee "$run_dir/tests.log"
