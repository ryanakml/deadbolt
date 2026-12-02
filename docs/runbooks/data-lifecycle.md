# Data lifecycle and project deletion

Run input, output, detailed event history and referenced artifacts are retained while a run is active and for 30 days after it reaches a terminal state. The Inspector keeps a status summary and marks an expired payload. A rerun of an expired run needs fresh input. Reusing a create-run key after its terminal retention window may create a new run. Keep a separate business identity for longer deduplication.

Task logs expire after seven days. Apply the seven-day policy in [the trace storage configuration](../../deploy/telemetry/tempo-retention.yaml) when deploying the trace backend. [Grafana Tempo configuration reference](https://grafana.com/docs/tempo/latest/configuration/manifest/). Audit events and usage records expire after 90 days. There are no customer retention tiers.

## Environment usage

Settings shows the current environment reservation and the last 90 days of recorded usage. Meters use source IDs and commit with the corresponding operation.

| Meter                    | Source and units                                                                |
| ------------------------ | ------------------------------------------------------------------------------- |
| Accepted runs            | One per committed run                                                           |
| Task attempts            | One per claimed attempt, including an attempt that never starts                 |
| Task execution           | Milliseconds from acknowledged start to completion, capped at the task deadline |
| Artifact bytes finalized | Uploaded bytes verified at finalization                                         |
| Task log bytes           | UTF-8 message bytes accepted by the log API                                     |

Approval and timer waits do not create execution duration. The artifact reservation includes pending uploads and ready artifacts. Historical usage begins when metering is installed. The report describes usage and service limits without billing or an SLA.

## Delete a project

Use **Settings → Delete a project** as an active Owner. Select **Cancel** or **Wait** for active work and confirm the project.

1. New runs, enrollments, schedules and key creation stop. Existing API keys are revoked and webhook endpoints are disabled.
2. **Cancel** requests durable cancellation immediately. **Wait** allows existing workers to finish and cancels remaining runs one hour before the seven-day deadline. Cancellation can leave an external side effect unconfirmed.
3. The control plane archives a minimal tombstone in the artifact bucket outside the database backup timeline before acknowledging the request. If the archive is temporarily unavailable, retry with the same idempotency key.
4. Once the workers are frozen and signed uploads have expired, the background worker deletes objects and then the project records. The ledger remains as recovery evidence.

Confirm deletion by checking project absence, the `PURGED` ledger state and object absence. If deletion stalls, check the target project's unsettled runs, worker freeze time and the object store's authorization and connectivity. Each sweep records which project it attempted. Eligible projects take turns so an object-store failure leaves later projects able to purge. A resumed sweep uses the same tombstone and object keys. Escalate a pending purge approaching its deadline.

## Restore

Keep customer access closed while [the restore procedure](backup-and-disaster-recovery.md) reapplies the journal. The recovery identity needs list access to the reserved journal prefix. The application needs write access, and the artifact lifecycle policy must exclude the journal prefix. Use the dedicated encrypted artifact bucket configured through the staging environment.

The isolated disaster drill replays the ledger on its recovered database without deleting objects from the shared bucket. Live recovery also removes restored project objects before clearing the access gate. Verify the deletion ledger check and restored project absence before reopening read-only access.

Encrypted backup copies expire after 30 days. Retain the journal for at least as long as any restorable database copy. Hosted provider exceptions and manual release acceptance belong in the staging evidence.
