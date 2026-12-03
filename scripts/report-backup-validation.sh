#!/usr/bin/env bash
# Source this file so callers can preserve their original backup exit status.
report_backup_validation() {
  local check="$1" outcome="$2"
  local endpoint="${DEADBOLT_ALERTMANAGER_URL:-}"
  [[ -n "$endpoint" && "${DRY_RUN:-false}" != "true" ]] || return 0
  local now end
  now=$(date -u '+%Y-%m-%dT%H:%M:%SZ') || return 1
  end="$now"
  if [[ "$outcome" -ne 0 ]]; then
    end=$(date -u -d '+24 hours' '+%Y-%m-%dT%H:%M:%SZ' 2>/dev/null ||
      date -u -v+24H '+%Y-%m-%dT%H:%M:%SZ') || return 1
  fi
  printf '[{"labels":{"alertname":"DeadboltBackupValidationFailed","severity":"critical","check":"%s"},"annotations":{"summary":"Deadbolt backup or restore validation failed","runbook":"backup-and-disaster-recovery.md"},"startsAt":"%s","endsAt":"%s"}]' \
    "$check" "$now" "$end" |
    curl --fail --silent --show-error --max-time 3 --header 'Content-Type: application/json' \
      --data-binary @- "${endpoint%/}/api/v2/alerts" >/dev/null
}
