#!/usr/bin/env bash

validate_staging_webhook_key() {
  # Count raw bytes and use the same ASCII hex digits as Go's hex decoder.
  local LC_ALL=C
  local key="${DEADBOLT_WEBHOOK_ENCRYPTION_KEY:-}"
  [[ "${#key}" -eq 32 || "$key" =~ ^[0-9a-fA-F]{64}$ ]]
}

check_running_staging_webhook_keys() {
  local containers container entry
  containers=$(docker ps --format '{{.Names}}') || return 1
  while IFS= read -r container; do
    case "$container" in
      deadbolt-staging-control-plane-blue|deadbolt-staging-control-plane-green)
        # The suffix preserves trailing newlines for an exact comparison.
        entry=$(docker inspect --format '{{range .Config.Env}}{{if eq (index (split . "=") 0) "DEADBOLT_WEBHOOK_ENCRYPTION_KEY"}}{{printf "%s." .}}{{end}}{{end}}' "$container") || return 1
        if [[ "$entry" != "DEADBOLT_WEBHOOK_ENCRYPTION_KEY=${DEADBOLT_WEBHOOK_ENCRYPTION_KEY}." ]]; then
          return 1
        fi
        ;;
    esac
  done <<< "$containers"
}
