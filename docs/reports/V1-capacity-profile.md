# V1 capacity and recovery profile

This is the local implementation evidence for #45 and Blueprint §27.2. The
GitHub capacity job repeats the workload with a separate control-plane process
limited to four vCPUs and 8 GiB, plus PostgreSQL at two vCPUs and 1.5 GiB. The
job records the runner's resources and both container limits before measuring.

## Workload and reproduction

The driver sends ten concurrent create-run requests across two environments.
Each run has ten independent task nodes and a 10 KiB JSON input. Fifty
authenticated worker sessions use the real HTTP protocol to claim and start
two attempts each. The driver holds those leases until PostgreSQL shows 50
per environment, then completes them and observes every committed terminal
event through the Inspector history endpoint. The driver emulates task
execution with immediate completions and does not measure customer-code time.

The recovery probe drives ten due delay timers and ten lease replacements
using the database clock and durable timestamps. Its replacement latency
subtracts the scheduled retry backoff.

```sh
DEADBOLT_TEST_CAPACITY=1 GOMAXPROCS=4 \
  go test -v ./tests/integration -run '^TestV1Capacity(Profile|RecoveryLatencies)$' -count=1

go test -v ./tests/integration -run '^Test(M2ClaimContentionMeasurement|ClaimConcurrencyCapsAndQuotaWait|SchedulerFairnessRoundRobinAcrossEnvironments|HistoryLimitBoundaryAndAtomicTerminalization|LogPressurePreservesCorrectnessEvents|TelemetryOutageDoesNotBlockRun|BrokerManagerDBBackedRecoveryLifecycle)$' -count=2
```

Set `TEST_DATABASE_URL` to an isolated Docker PostgreSQL instance for both
commands. The optional `DEADBOLT_CAPACITY_CONTROL_PLANE_URL` points at a
separate control plane using the same test cluster and
`deadbolt_integration_test` database. The GitHub workflow shows the provisioning
and launch commands for the separate process.

## December 2 local sample

The separate control plane used Go 1.27.4 on Linux arm64 with a declared
four-vCPU, 8 GiB container limit. The Docker VM had 3.89 GiB available overall.
PostgreSQL 16.16 had two vCPUs and 1.5 GiB. NATS JetStream was connected and
the OpenTelemetry exporter was configured. Local results describe this host
and fixture. Release hardware acceptance remains a separate measurement.

| Signal                                                | Samples |    p50 |    p95 |    p99 |  Target | Result |
| ----------------------------------------------------- | ------: | -----: | -----: | -----: | ------: | ------ |
| Run acceptance                                        |      10 | 238 ms | 306 ms | 306 ms | <500 ms | Met    |
| Eligible step to claim                                |     100 | 2.36 s | 2.95 s | 3.19 s |    <2 s | Missed |
| Overdue delay timer                                   |      10 | 364 ms | 400 ms | 400 ms |    <2 s | Met    |
| Expired lease to replacement claim, excluding backoff |      10 | 360 ms | 763 ms | 763 ms |   <10 s | Met    |
| Committed event visible in Inspector history          |      10 | 138 ms | 279 ms | 279 ms |    <2 s | Met    |

A separate in-process burst also missed ready-to-claim p95 at 4.07 seconds.
Track the claim target as a release blocker. Compare environment admission
lock wait and claim candidate revalidation under the same burst before
changing query shapes or batching. The separate two-worker contention probe used `idx_run_steps_eligible`
and reported 0.069 ms execution time for the ready-candidate query and
14.57 ms p95 for claim RPCs. Those measurements cover a smaller workload
and leave the 100-attempt miss open. The full fairness, event reserve,
broker outage, log pressure, and telemetry outage sequence passed twice
against a fresh PostgreSQL cluster.

## December 3 claim-path tuning

The pre-tuning [CI reference run](https://github.com/ryanakml/deadbolt/actions/runs/47017498013/job/143950569213)
held 100 live leases and measured an 11.66 s ready-to-claim p95. Local
sampling found the largest group of observed PostgreSQL locks on environment
admission. Claim also repeated a lease count for a pool even though the
environment cap already covers those leases. Compatibility reconciliation
rewrote deployment rows on worker polls with a stable inventory.

The tuned path skips unchanged deployment writes, counts live leases once
per environment, and reuses the parsed immutable deployment manifest.
The [first tuning CI run](https://github.com/ryanakml/deadbolt/actions/runs/47019658396/job/143957871599)
still missed the target at 4.53 s p95. The next change selects and claims
ordinary work in one admission transaction, so concurrent workers avoid
starting from stale copies of the same candidate set. For artifact-backed
work, the scheduler releases admission locks before provider I/O and
revalidates the candidate in a new transaction. The stalled-provider
regression checks that a separate ordinary claim can proceed while the
object store waits. Environment caps and tenant scoping continue to apply.

Each variant used three runs with the same fixture driver and warm
PostgreSQL 16.16 database, with one production control-plane process at a
time. Each control plane had 4 vCPU and 8 GiB container limits, PostgreSQL
had 2 vCPU and 1.5 GiB, and NATS was connected. The local Docker VM had
3.89 GiB total memory.

| Ready-to-claim p95, 100 attempts per run |   Run 1 |   Run 2 |   Run 3 |
| ---------------------------------------- | ------: | ------: | ------: |
| Before tuning                            | 2.005 s | 1.900 s | 2.458 s |
| Fewer writes and repeated reads          | 1.984 s | 1.865 s | 1.726 s |
| Ordinary claims in one transaction       | 0.995 s | 1.057 s | 0.786 s |

All three single-transaction runs held 50 live leases per environment and
met the other p95 targets. Acceptance ranged from 117 to 142 ms, Inspector
visibility from 76 to 82 ms, overdue timers from 101 to 198 ms, and
expired lease replacement from 285 to 554 ms excluding retry backoff.
Use the final CI job and release candidate evidence to verify the target
on the reference profile.

## Storage and signals

The warm local fixture database grew by 999,424 bytes during the saturation
run. After the run, PostgreSQL reported 638,976 bytes for run events, 614,400
for runs, 557,056 for outbox events, 425,984 for usage records, 278,528 for task
attempts, and 57,344 for task logs. Relation sizes include existing fixture
rows, indexes, and allocated pages. The measurement captures storage volume.
A hosted retention window and provider billing are needed for monetary cost.

V1 keeps 50 concurrent attempts and 50 worker sessions per environment, two
simultaneous assignments per worker poll, 20 new runs per second with a burst
of 40, and a terminal-event reserve inside the 20,000-event run limit. Task
diagnostics retain the 16 KiB line and 1 MiB attempt budgets. Prometheus alerts
when task-log drops rise, alongside the outbox-age and metrics-availability
alerts. Evaluate the broker and telemetry fault results independently of the
healthy-dependency latency samples.
