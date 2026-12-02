#!/usr/bin/env bash

validate_staging_webhook_key() {
  # Count raw bytes and use the same ASCII hex digits as Go's hex decoder.
  local LC_ALL=C
  local key="${DEADBOLT_WEBHOOK_ENCRYPTION_KEY:-}"
  [[ "${#key}" -eq 32 || "$key" =~ ^[0-9a-fA-F]{64}$ ]]
}
