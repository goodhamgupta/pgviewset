#!/usr/bin/env bash
set -euo pipefail

action="${1:-}"
runtime_dir="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
socket_path="${runtime_dir}/podman/podman.sock"
temporary_dir="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
log_path="${temporary_dir}/pgviewkit-podman-service.log"
pid_path="${temporary_dir}/pgviewkit-podman-service.pid"

start_service() {
  mkdir -p "$(dirname "${socket_path}")"

  if podman --remote --url "unix://${socket_path}" info >/dev/null 2>&1; then
    write_compose_endpoint
    return
  fi

  podman system service --time 0 "unix://${socket_path}" \
    >"${log_path}" 2>&1 &
  service_pid=$!
  printf '%s\n' "${service_pid}" >"${pid_path}"

  for _ in {1..30}; do
    if podman --remote --url "unix://${socket_path}" info >/dev/null 2>&1; then
      write_compose_endpoint
      return
    fi

    if ! kill -0 "${service_pid}" 2>/dev/null; then
      break
    fi

    sleep 1
  done

  printf 'Podman API service did not become ready.\n' >&2
  if [[ -f "${log_path}" ]]; then
    sed -n '1,200p' "${log_path}" >&2
  fi
  return 1
}

write_compose_endpoint() {
  if [[ -z "${GITHUB_ENV:-}" ]]; then
    printf 'DOCKER_HOST=unix://%s\n' "${socket_path}"
    return
  fi

  printf 'DOCKER_HOST=unix://%s\n' "${socket_path}" >>"${GITHUB_ENV}"
}

stop_service() {
  if [[ ! -f "${pid_path}" ]]; then
    return
  fi

  read -r service_pid <"${pid_path}"
  if [[ -n "${service_pid}" ]] && kill -0 "${service_pid}" 2>/dev/null; then
    kill "${service_pid}"
  fi
}

case "${action}" in
  start)
    start_service
    ;;
  stop)
    stop_service
    ;;
  *)
    printf 'Usage: %s {start|stop}\n' "$0" >&2
    exit 64
    ;;
esac
