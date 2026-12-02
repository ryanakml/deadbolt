# Execution observability

Use the Run Inspector and its events to confirm execution decisions. Prometheus,
Tempo, and Loki provide aggregate signals and short-lived diagnostics. The
reference stack retains seven days of metrics, traces, and platform logs.
Export queues are bounded and can discard telemetry during overload or outages.
A gap in Grafana can coexist with a complete Inspector history. Task logs
remain in the tenant-scoped Inspector and retain their existing ingestion and
retention limits.

## Reference stack

Start the local stack with the pinned containers and set the HTTP OTLP endpoint
for the control plane.

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 \
  docker compose -f deploy/compose/docker-compose.yml \
  --profile core --profile telemetry up -d
```

Grafana is available on loopback port 3001. Prometheus and Alertmanager are on
loopback ports 9090 and 9093. Tempo and Loki are on the Docker network.
Use the deployment's private operator access and password on shared hosts.
The in-repo Alertmanager profile records alerts locally. Set
`DEADBOLT_ALERTMANAGER_CONFIG=../telemetry/alertmanager-webhook.yaml`
and set `DEADBOLT_OPERATOR_WEBHOOK_URL_FILE` to the absolute path of a file
containing the private HTTPS receiver URL. Keep the file outside the repository
and readable by the Alertmanager container user. The telemetry CI smoke uses
this configuration with an isolated HTTP receiver and requires an actual
notification delivery.

In Grafana Explore, query `deadbolt_execution_metrics_available` and
`deadbolt_outbox_metrics_available` before interpreting queue charts. A zero
means the corresponding database read failed, and a missing series can
indicate an unreachable collector or a stopped control plane. Query
`deadbolt_expired_lease_age_seconds` and `deadbolt_scheduler_loop_lag_seconds`
when recovery or scheduling appears slow. A rising
`deadbolt_task_logs_dropped_total` identifies incomplete task diagnostics.

Find a run ID in the Inspector, then search Tempo with
`{ span.run.id = "<run-id>" }`. Use the span links to find the acceptance
anchor and, when a worker supplied W3C context, the claim that preceded the
operation. Older or expired runs can have links to spans outside the retention
window. Loki query `{service_name="deadbolt-control-plane"} | run_id="<run-id>"`
finds structured execution diagnostics. Open a record's trace ID in Tempo.
Telemetry carries operation and correlation identifiers. Payloads, raw task
logs, credentials, and provider error bodies stay outside the telemetry export.

The Failure Explorer accepts a run reason code, immutable deployment UUID,
worker UUID, and a created-at time range. The browser converts local times to
UTC. The start is inclusive and the end is exclusive. Worker matches are
based on retained attempts, including attempts assigned before worker
drain. Expired run or attempt records can reduce the available results.

## Alert response

The on-call platform operator owns the incident timeline and records redacted
request and run identifiers. Confirm symptoms with the Inspector and the
read-only diagnosis in the linked runbook before changing admission,
dispatch, credentials, or external delivery.

| Signal                                 | Threshold                                   | First check                                                                                                                         |
| -------------------------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| Ready work with idle compatible worker | More than 60 seconds                        | Confirm pinned bundle, worker state, and admission capacity in [queued work](broker-outage-and-stuck-work.md).                      |
| Outbox age                             | More than 60 seconds                        | Check dispatcher and NATS in [broker outage](broker-outage-and-stuck-work.md).                                                      |
| Ready work without compatible worker   | More than 300 seconds                       | Compare the run's pinned bundle digest with worker advertisements in [missing deployment](#missing-deployment-or-corrupt-artifact). |
| Open reconciliation hold               | More than 3600 seconds                      | Review independent side-effect evidence in [disaster and reconciliation](backup-and-disaster-recovery.md).                          |
| Backup or restore validation failure   | On check failure                            | Review [backup and restore integrity](backup-and-disaster-recovery.md).                                                             |
| Missing execution metrics              | After one minute of unavailable source data | Review scrape targets, consumer health and export queues.                                                                           |

The local alert routing test can use a readiness invocation with deliberately
empty backup inputs. Its early validation fails before it reaches PostgreSQL
or object storage.

```sh
DEADBOLT_ALERTMANAGER_URL=http://127.0.0.1:9093 \
  DEADBOLT_STORAGE_S3_BUCKET= DEADBOLT_WAL_ARCHIVE_DIR= \
  ./scripts/check-backup-readiness.sh

curl -fsS http://127.0.0.1:9093/api/v2/alerts
```

Expect a nonzero validation exit and the firing
`DeadboltBackupValidationFailed` alert with `check=readiness`. Confirm
notification receipt through the team's on-call channel during hosted
acceptance.

## Telemetry loss or log flood

- **Signals** include missing or zero metric availability, collector export
  failures, stalled trace and log queries, and an increasing task-log drop count.
- **Read-only diagnosis** compares the control plane's metric endpoint with
  Prometheus targets and collector logs. Check run revisions and event
  sequences in the Inspector and look for queue growth.
- **Mitigation** restores the collector or backend capacity and preserves the
  telemetry queue limits. Isolate an unusually noisy workload through the
  normal admission and worker controls if it also stresses execution.
- **Side effects** include gaps in diagnostic history. Task outcomes and
  reconciliation decisions continue to use committed state and provider evidence.
- **Verification** queries a new attempt trace, platform log, and metric
  sample and confirms execution state converged in the Inspector.
- **Rollback** restores the last known collector configuration or clears the
  OTLP endpoint. Validate execution through the same Inspector and health checks.

## Widespread lease loss

- **Signals** include increasing expired lease age, attempts marked lost,
  retries, and reconciliation holds across multiple workers.
- **Read-only diagnosis** compares worker heartbeats, active epochs, lease
  expiry, scheduler lag, DB connectivity, and pinned bundle availability.
- **Mitigation** restores connectivity, drains suspect workers, and lets the
  reconciler fence stale owners. Use the recovery policy and provider ledger
  before releasing an unknown-outcome hold.
- **Side effects** include work already applied by a disconnected worker.
  Retrying an unfenced external effect can duplicate it.
- **Verification** confirms expired lease age returns to zero, the Inspector
  shows fresh ownership or an explicit hold, and provider evidence agrees.
- **Rollback** keeps suspect workers drained and restores the previous worker
  image or network configuration before gradual renewal.

## Missing deployment or corrupt artifact

- **Signals** include an increasing workerless queue age or the Inspector's
  artifact unavailable reason.
- **Read-only diagnosis** compares the run's pinned deployment and required
  digest with worker advertisements and the verified object digest. Check
  object version and retention state through operator storage access.
- **Mitigation** restores the verified immutable bytes or reinstalls a worker
  advertising the pinned bundle. Leave unresolved runs in their current
  durable state pending operator review.
- **Side effects** include a corrupted result reference that may outlive the
  worker lease. Verify external outcomes before any operator resumption.
- **Verification** checks byte integrity and performs a new disposable run
  through the intended bundle and scoped artifact read.
- **Rollback** drains the changed worker or reverts the storage configuration
  to its verified version. Preserve the original run's deployment pin.

## Webhook backlog

- **Signals** include exhausted deliveries and increasing age of pending
  deliveries while run history continues to settle.
- **Read-only diagnosis** examines delivery status, attempt counts, retry times,
  and endpoint event IDs. Correlate the terminal event with the receiver's
  independently recorded receipt.
- **Mitigation** restores the approved endpoint or rotates its signing key
  through the existing operator controls, then redelivers selected events.
- **Side effects** include repeat delivery of a previously received event.
  Coordinate deduplication with the receiver using the event ID.
- **Verification** checks a fresh terminal event and its delivery timestamp and
  confirms the recipient observed the expected event.
- **Rollback** pauses the affected endpoint and restores its previous approved
  configuration. Keep delivery history for diagnosis.

## Credential compromise

- **Signals** include unexpected audit actor activity, token reuse, or provider
  evidence of access outside the authorized workload.
- **Read-only diagnosis** checks key IDs, session IDs, audit events, and
  provider access history without copying credential values.
- **Mitigation** revokes the affected session or key, removes unauthorized
  access, and rotates secrets at their issuing boundary. Hold uncertain
  execution until side effects have been reviewed.
- **Side effects** include in-flight requests that were already authorized and
  worker tasks that may have contacted external providers.
- **Verification** confirms revoked credentials are rejected, replacement
  credentials retain their intended scope, and audit history records the changes.
- **Rollback** restores the previous authorized configuration using a newly
  issued credential and retains the original revocation.

## Other incident procedures

[DB outage and disk exhaustion](ownership-recovery-and-db-outage.md),
[broker outage and stuck tasks](broker-outage-and-stuck-work.md),
[failed migration or release rollback](deployment-and-staging.md), and
[disaster restore](backup-and-disaster-recovery.md) provide the procedures
for these incidents.

`/livez` reports process liveness. `/readyz` checks whether the instance can
admit work. Use the documented release drills and evidence to determine
whether to approve a candidate.
