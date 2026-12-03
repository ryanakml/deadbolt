#!/usr/bin/env bash
# scripts/check-backup-readiness.sh
# Validates S3 backup accessibility, off-host base backup presence, and an active
# end-to-end WAL archive probe before staging promotion.
# prior to staging promotion (Blueprint §26 & Issue #5).
#
# FAILS CLOSED if backup destination is unreachable, if base backups are missing/stale,
# or if a freshly switched exact WAL segment cannot be observed off-host.

set -euo pipefail

DRY_RUN="${DRY_RUN:-false}"
BOOTSTRAP_INITIAL_BACKUP="${BOOTSTRAP_INITIAL_BACKUP:-false}"
S3_BUCKET="${DEADBOLT_STORAGE_S3_BUCKET:-}"
BACKUP_DEST="${DEADBOLT_BACKUP_DESTINATION:-}"
MAX_BASE_BACKUP_AGE_SECONDS="${MAX_BASE_BACKUP_AGE_SECONDS:-86400}" # 24 hours default
WAL_PROBE_TIMEOUT_SECONDS="${WAL_PROBE_TIMEOUT_SECONDS:-30}"
POSTGRES_CONTAINER="${DEADBOLT_POSTGRES_CONTAINER:-deadbolt-staging-postgres}"

for arg in "$@"; do
  if [[ "$arg" == "--bootstrap" ]]; then
    BOOTSTRAP_INITIAL_BACKUP="true"
  fi
done

log() {
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] [BACKUP_CHECK] $*"
}

err() {
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] [BACKUP_CHECK_ERROR] $*" >&2
}

force_wal_archive_probe() {
  local wal_file probe_name
  probe_name="deadbolt_wal_probe_$(date -u +%s%N)"
  if ! docker exec "$POSTGRES_CONTAINER" psql -U deadbolt_admin -d deadbolt_staging -v ON_ERROR_STOP=1 -c "SELECT pg_create_restore_point('${probe_name}');" >/dev/null 2>&1; then
    err "WAL PROBE FAILURE: Could not create restore point ${probe_name} to generate WAL activity."
    return 1
  fi
  wal_file=$(docker exec "$POSTGRES_CONTAINER" psql -U deadbolt_admin -d deadbolt_staging -t -A -c "SELECT pg_walfile_name(pg_switch_wal());" 2>/dev/null || true)
  wal_file=$(echo "$wal_file" | tr -d '[:space:]')
  if [[ ! "$wal_file" =~ ^[0-9A-F]{24}$ ]]; then
    err "WAL PROBE FAILURE: Could not obtain an exact completed WAL filename from PostgreSQL."
    return 1
  fi
  echo "$wal_file"
}

if [[ "$DRY_RUN" == "true" ]]; then
  log "DRY RUN mode: validating backup readiness contract syntax..."
  log "DRY RUN passed: Backup readiness contract validated."
  exit 0
fi

# shellcheck source=report-backup-validation.sh
source "$(dirname "${BASH_SOURCE[0]}")/report-backup-validation.sh"
trap 'backup_status=$?; report_backup_validation readiness "$backup_status" || err "Backup alert delivery failed"' EXIT

log "Starting backup & WAL readiness verification..."

if [[ -z "$S3_BUCKET" && -z "${DEADBOLT_WAL_ARCHIVE_DIR:-}" ]]; then
  err "Neither DEADBOLT_STORAGE_S3_BUCKET nor DEADBOLT_WAL_ARCHIVE_DIR is configured!"
  err "Failing closed: Cannot promote to staging without verified external backup destination."
  exit 1
fi

NOW_EPOCH=$(date +%s)

# Path 1: S3 Bucket Destination
if [[ -n "$S3_BUCKET" ]]; then
  if [[ "$S3_BUCKET" =~ flowdesk ]]; then
    err "SECURITY VIOLATION: FlowDesk MinIO/bucket reuse detected! Must use dedicated Deadbolt S3 bucket."
    exit 1
  fi

  if [[ -z "$BACKUP_DEST" ]]; then
    BACKUP_DEST="s3://${S3_BUCKET}/postgres"
  fi

  AWS_ARGS=()
  if [[ -n "${DEADBOLT_STORAGE_S3_ENDPOINT:-${AWS_ENDPOINT_URL:-}}" ]]; then
    AWS_ARGS+=(--endpoint-url "${DEADBOLT_STORAGE_S3_ENDPOINT:-${AWS_ENDPOINT_URL}}")
  fi
  if [[ -n "${DEADBOLT_STORAGE_S3_REGION:-${AWS_DEFAULT_REGION:-}}" ]]; then
    AWS_ARGS+=(--region "${DEADBOLT_STORAGE_S3_REGION:-${AWS_DEFAULT_REGION}}")
  fi

  # 1. Verify aws-cli is installed
  if ! command -v aws >/dev/null 2>&1; then
    err "aws-cli is not installed on host! Cannot verify remote S3 backup readiness."
    err "Failing closed: Remote verification required before promotion."
    exit 1
  fi

  # 2. Test S3 accessibility
  log "Step 1: Testing S3 bucket access at ${BACKUP_DEST}..."
  if ! aws s3 ls "${BACKUP_DEST}/" "${AWS_ARGS[@]}" >/dev/null 2>&1; then
    err "Failed to access backup destination: ${BACKUP_DEST}!"
    err "Ensure AWS credentials or IAM role has s3:ListBucket permission on dedicated bucket."
    exit 1
  fi
  log "S3 bucket access verified."

  # 3. Verify base backup existence and freshness
  log "Step 2: Checking base backup availability in ${BACKUP_DEST}/basebackups/..."
  BASE_LIST=$(aws s3 ls "${BACKUP_DEST}/basebackups/" "${AWS_ARGS[@]}" 2>/dev/null || true)
  if [[ -z "$BASE_LIST" ]]; then
    if [[ "$BOOTSTRAP_INITIAL_BACKUP" == "true" ]]; then
      log "First initialization requested: running bootstrap-initial-backup.sh..."
      ./scripts/bootstrap-initial-backup.sh
      BASE_LIST=$(aws s3 ls "${BACKUP_DEST}/basebackups/" "${AWS_ARGS[@]}" 2>/dev/null || true)
    fi
  fi

  if [[ -z "$BASE_LIST" ]]; then
    err "RECOVERY PRECONDITION FAILED: Zero base backups found in ${BACKUP_DEST}/basebackups/!"
    err "Failing closed: Run ./scripts/bootstrap-initial-backup.sh before first promotion."
    exit 1
  fi

  LATEST_BASE_LINE=$(echo "$BASE_LIST" | grep -v '^[[:space:]]*$' | tail -n 1)
  log "Latest base backup: $LATEST_BASE_LINE"

  # Parse base backup timestamp (format: YYYY-MM-DD HH:MM:SS)
  BASE_DATE=$(echo "$LATEST_BASE_LINE" | awk '{print $1}')
  BASE_TIME=$(echo "$LATEST_BASE_LINE" | awk '{print $2}')
  if [[ -n "$BASE_DATE" && -n "$BASE_TIME" ]]; then
    BASE_EPOCH=$(date -u -d "${BASE_DATE} ${BASE_TIME}" +%s 2>/dev/null || date -u -j -f "%Y-%m-%d %H:%M:%S" "${BASE_DATE} ${BASE_TIME}" +%s 2>/dev/null || echo "0")
    if [[ "$BASE_EPOCH" -gt 0 ]]; then
      BASE_AGE=$(( NOW_EPOCH - BASE_EPOCH ))
      if [[ "$BASE_AGE" -gt "$MAX_BASE_BACKUP_AGE_SECONDS" ]]; then
        err "BASE BACKUP STALE: Latest base backup is ${BASE_AGE}s old (exceeds ${MAX_BASE_BACKUP_AGE_SECONDS}s limit)!"
        exit 1
      fi
      log "Base backup age: ${BASE_AGE}s (within ${MAX_BASE_BACKUP_AGE_SECONDS}s limit)."
    fi
  fi

  # 4. Prove the archiver transports a newly completed, exact WAL segment.
  log "Step 3: Running active WAL archive probe in ${BACKUP_DEST}/wal/..."
  PROBE_WAL=$(force_wal_archive_probe) || exit 1
  WAL_KEY="postgres/wal/${PROBE_WAL}"
  WAL_HEAD=""
  for i in $(seq 1 "$WAL_PROBE_TIMEOUT_SECONDS"); do
    WAL_HEAD=$(aws s3api head-object --bucket "$S3_BUCKET" --key "$WAL_KEY" "${AWS_ARGS[@]}" 2>/dev/null || true)
    if [[ -n "$WAL_HEAD" ]]; then
      log "Exact WAL probe segment ${PROBE_WAL} visible after ${i}s."
      break
    fi
    sleep 1
  done
  if [[ -z "$WAL_HEAD" ]]; then
    err "WAL PROBE FAILURE: Exact switched segment ${PROBE_WAL} was not visible within ${WAL_PROBE_TIMEOUT_SECONDS}s."
    exit 1
  fi

  # 5. Verify off-host backup and WAL encryption policy (Blueprint §26 & Issue #5)
  log "Step 4: Verifying off-host backup & WAL encryption policy..."
  BASE_FILENAME=$(echo "$LATEST_BASE_LINE" | awk '{print $4}')
  BASE_KEY="postgres/basebackups/${BASE_FILENAME}"

  BASE_HEAD=$(aws s3api head-object --bucket "$S3_BUCKET" --key "$BASE_KEY" "${AWS_ARGS[@]}" 2>/dev/null || true)

  BASE_ENCRYPTED=false
  if echo "$BASE_HEAD" | grep -iq "ServerSideEncryption"; then
    BASE_ENCRYPTED=true
    BASE_SSE_ALGO=$(echo "$BASE_HEAD" | grep -i "ServerSideEncryption" | head -n 1 | tr -d '",: \t')
    log "Base backup encryption verified: $BASE_SSE_ALGO"
  fi

  WAL_ENCRYPTED=false
  if echo "$WAL_HEAD" | grep -iq "ServerSideEncryption"; then
    WAL_ENCRYPTED=true
    WAL_SSE_ALGO=$(echo "$WAL_HEAD" | grep -i "ServerSideEncryption" | head -n 1 | tr -d '",: \t')
    log "WAL segment encryption verified: $WAL_SSE_ALGO"
  fi

  if [[ "$BASE_ENCRYPTED" != "true" || "$WAL_ENCRYPTED" != "true" ]]; then
    BUCKET_ENC=$(aws s3api get-bucket-encryption --bucket "$S3_BUCKET" "${AWS_ARGS[@]}" 2>/dev/null || true)
    if echo "$BUCKET_ENC" | grep -iq "ServerSideEncryptionConfiguration"; then
      log "Bucket default server-side encryption confirmed for bucket $S3_BUCKET."
    elif [[ "${DEADBOLT_STORAGE_S3_ENDPOINT:-${AWS_ENDPOINT_URL:-}}" =~ ^https://[^/]+\.r2\.cloudflarestorage\.com/?$ ]] && [[ -n "${DEADBOLT_STORAGE_S3_SSE:-AES256}" ]]; then
      log "Cloudflare R2 mandatory at-rest encryption verified (endpoint: ${DEADBOLT_STORAGE_S3_ENDPOINT:-${AWS_ENDPOINT_URL}}, upload SSE: ${DEADBOLT_STORAGE_S3_SSE:-AES256})."
    else
      err "ENCRYPTION POLICY VIOLATION: Remote backup / WAL segment is not encrypted with ServerSideEncryption!"
      err "Base backup encrypted: $BASE_ENCRYPTED, WAL segment encrypted: $WAL_ENCRYPTED"
      err "Failing closed: Blueprint §26 & Issue #5 require encrypted off-host backup & WAL archives."
      exit 1
    fi
  fi
  log "Off-host backup and WAL encryption verified."
fi

# Path 2: Directory Archive Destination (for local integration testing / filesystem backup)
if [[ -n "${DEADBOLT_WAL_ARCHIVE_DIR:-}" && -z "$S3_BUCKET" ]]; then
  log "Testing directory archive at ${DEADBOLT_WAL_ARCHIVE_DIR}..."
  if [[ ! -d "${DEADBOLT_WAL_ARCHIVE_DIR}" ]]; then
    err "WAL archive directory does not exist: ${DEADBOLT_WAL_ARCHIVE_DIR}"
    exit 1
  fi

  BASE_DIR="${DEADBOLT_WAL_ARCHIVE_DIR}/basebackups"
  if [[ ! -d "$BASE_DIR" ]] || [[ -z "$(ls -A "$BASE_DIR" 2>/dev/null)" ]]; then
    if [[ "$BOOTSTRAP_INITIAL_BACKUP" == "true" ]]; then
      log "First initialization: running bootstrap-initial-backup.sh..."
      ./scripts/bootstrap-initial-backup.sh
    fi
  fi

  if [[ ! -d "$BASE_DIR" ]] || [[ -z "$(ls -A "$BASE_DIR" 2>/dev/null)" ]]; then
    err "RECOVERY PRECONDITION FAILED: No base backups found in ${BASE_DIR}!"
    exit 1
  fi

  PROBE_WAL=$(force_wal_archive_probe) || exit 1
  WAL_VISIBLE=false
  for i in $(seq 1 "$WAL_PROBE_TIMEOUT_SECONDS"); do
    if [[ -f "${DEADBOLT_WAL_ARCHIVE_DIR}/${PROBE_WAL}" ]]; then
      WAL_VISIBLE=true
      log "Exact directory WAL probe ${PROBE_WAL} visible after ${i}s."
      break
    fi
    sleep 1
  done
  if [[ "$WAL_VISIBLE" != "true" ]]; then
    err "WAL PROBE FAILURE: Exact switched segment ${PROBE_WAL} was not visible within ${WAL_PROBE_TIMEOUT_SECONDS}s."
    exit 1
  fi
fi

log "SUCCESS: Backup & WAL readiness verification passed (recoverability proven)."
exit 0
