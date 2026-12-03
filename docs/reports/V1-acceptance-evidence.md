# V1 acceptance evidence

Refs #48 and Blueprint §§23, 28–31. Run the integration fixtures against an
isolated Docker PostgreSQL instance. Artifact cases also need test object
storage. The CI integration shards run the repository suite. The local
checklist below records what each fixture demonstrates and where evidence
remains incomplete.

## Failure matrix

| Case | Automated fixture                                                                                                               | Expected visible result                                                                                                                  |
| ---- | ------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| F-01 | `TestCreateRunPreCommitFailureRollsBack`, `TestCreateRunPostCommitFailureReplaysSameID`                                         | An uncommitted run is absent. Replaying a committed request returns its original ID.                                                     |
| F-02 | `TestOutboxPublishCrashAndRedeliverySafety`                                                                                     | A duplicate broker hint never creates a second active attempt.                                                                           |
| F-03 | `TestReconcileReadyWorkSurvivesBrokerDataLossAndIsIdempotent`                                                                   | Committed work remains discoverable while transport is degraded.                                                                         |
| F-04 | `TestConcurrentAuthenticatedClaimsHaveOneAuthority`                                                                             | Exactly one lease is admitted.                                                                                                           |
| F-05 | `TestM2_TwoWorkerABCRecoveryKillDuringB`                                                                                        | B recovers after loss and completed A is preserved.                                                                                      |
| F-06 | `TestWorkerRunningLeaseExpiryAndDurableRecovery`                                                                                | A stale owner cannot renew or complete a reassigned attempt.                                                                             |
| F-07 | `TestM2_UnknownExternalEffectLostResponseHoldsForReconciliation`                                                                | The unknown result requires reconciliation.                                                                                              |
| F-08 | `TestCompletionPostCommitFailureReplaysWithoutDuplicateEffects`, `TestCompletionDigestConflictAfterCommit`                      | Identical completion replays. Changed completion conflicts.                                                                              |
| F-09 | `TestRetryBackoffPersistsTimerAndFires`, `TestDelaySchedulerRestartUsesPersistedTimer`                                          | Persisted due times survive restart and fire once.                                                                                       |
| F-10 | `TestWorkerStopsAndRecoversDuringDatabaseOutage`, `TestReconcileReadyWorkFailsClosedWhenDatabaseUnavailable`                    | Readiness and admission return 503. A live Agent loses heartbeats, stops its Node task, and resumes the run after PostgreSQL reconnects. |
| F-11 | `TestRunPinningAcrossRollbackAndPointerMove`                                                                                    | Existing runs retain the original deployment.                                                                                            |
| F-12 | `TestCancelCompletionFirstPreserved`, `TestCancelFirstRejectsLateResult`                                                        | The first valid terminal transition wins.                                                                                                |
| F-13 | `TestPauseClaimTransactionOrdering`, `TestPausedRetryDueAtPreservedSingleRefire`                                                | Pause fences claims and preserves the timer's original due time.                                                                         |
| F-14 | `TestApproval_ConcurrentDecisionsSingleWinner`, `TestApproval_ExpiryUsesDatabaseTimeBeforeSweeper`                              | One decision wins and the expired approval remains closed.                                                                               |
| F-15 | `TestParallelFailFast_RealAgent`                                                                                                | Failed branch stops live siblings and preserves committed output.                                                                        |
| F-16 | `TestChoiceMerge_RealAgent_SelectedBranch`, `TestChoiceMerge_MergeIgnoresUnselectedInternalDep`                                 | The selected branch alone satisfies the join.                                                                                            |
| F-17 | `TestScheduleOverlapAndMisfireAccounting`                                                                                       | Affected occurrences are recorded with overlap or misfire reasons.                                                                       |
| F-18 | `TestRunInspectorSSEReconnectAndCatchUp`, `TestRunInspectorSSERetentionGapResync`, `TestRunInspectorCrossTenantStreamRejection` | Authorized streams catch up or resync after retention. Foreign streams are denied.                                                       |
| F-19 | `TestWebhookRetryBackoffAndTerminalStatus`, `TestWebhookReceiverAcceptsBeforeResponseTimeout`                                   | After the receiver accepts and the response times out, retry preserves the event and delivery IDs and deduplicates the effect.           |
| F-20 | `TestArtifactOrphanGCCollectsSafely`, `TestCompleteVsGCRaceNoDanglingReference`                                                 | Orphans are collected and retained references stay usable.                                                                               |
| F-21 | `TestRunInspectorCrossTenantIsolation`, `TestWorkerGatewayAuthAndScopeBoundaries`, `TestArtifactOwnershipAndIsolation`          | Foreign resources return scope-appropriate denial without disclosing payloads.                                                           |
| F-22 | `TestCreateRunTokenBucketRefillAndAdmission429`, `TestClaimConcurrencyCapsAndQuotaWait`                                         | Admission returns the retry hint and accepted work waits for a slot.                                                                     |
| F-23 | `TestWorkerReconnectFencesPreviousSessions`, `TestConsecutiveMinorCompatibilityAndUnsupportedMajorRejection`                    | Previous credentials are fenced and supported versions remain usable.                                                                    |
| F-24 | `TestDisasterRecoveryExternalEffectSurvivesRestore`, `TestDatabasePointInTimeRecoveryDrill`                                     | The older database can coexist with a later provider effect. The restored run requires reconciliation.                                   |
| F-25 | `TestTelemetryOutageDoesNotBlockRun`, `TestLogPressurePreservesCorrectnessEvents`                                               | Diagnostics can drop while execution state remains available.                                                                            |
| F-26 | `TestActiveRunMigrationAndReadinessRollback`                                                                                    | Bad readiness prevents selection. A compatible previous binary completes the original attempt on the expanded schema.                    |
| F-27 | `TestConnectionPoolReuseF27`                                                                                                    | Reused connections reveal only the active scope.                                                                                         |
| F-28 | `TestM3_InvalidMappingAndSchema`, `TestReconcile_MappingFailureAfterRestart`                                                    | Invalid execution data fails with actionable typed detail.                                                                               |

## Requirement and invariant ownership

| Requirements                | Invariants                     | Evidence owner                                                                                               |
| --------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------ |
| REQ-PRODUCT-01, REQ-DX-01   | INV-14                         | #42 and #43 onboarding and browser journeys. The browser fixture below covers the authenticated Viewer path. |
| REQ-EXEC-01, REQ-DUR-01     | INV-02 through INV-09, INV-13  | The ownership, event, recovery, pinning and invalid-data fixtures above. #46 owns release rollback.          |
| REQ-CONTROL-01, REQ-TIME-01 | INV-08 through INV-10          | Pause, cancellation, approval, durable timer and schedule fixtures above.                                    |
| REQ-VERSION-01              | INV-02                         | Previous binary, deployment pin and agent compatibility fixtures above.                                      |
| REQ-SEC-01                  | INV-01, INV-04                 | #47 and the scope, worker, RLS and SSE fixtures above.                                                       |
| REQ-DATA-01                 | INV-01, INV-04, INV-09, INV-14 | #41 retention and deletion evidence and F-20, F-21 and F-22.                                                 |
| REQ-EVENT-01                | INV-06, INV-10, INV-11         | Outbox, SSE, schedule and delivery fixtures above.                                                           |
| REQ-OPS-01, REQ-CAP-01      | INV-11, INV-12, INV-14         | #44 telemetry, #45 measured capacity, and #46 release and restore.                                           |

## Browser verification

The real Chrome fixture signs in through the BFF and local OIDC fixture. The
full dashboard mode uses the production routes and PostgreSQL with a Viewer
and an isolated failed run. It checks filter results, labeled controls in the
browser's accessibility tree, the Tab sequence, and layout at three viewport
widths under both themes.

```sh
DEADBOLT_TEST_V1_BROWSER=1 CHROME_BIN=/path/to/chrome \
  go test -v ./tests/integration -run '^TestRealChromeBrowserSmoke$' -count=1

go test ./tests/integration/... -count=1
```

Use a pinned candidate for hosted browser acceptance. Record its digest,
manual screen-reader findings, contrast checks, slow network and reconnect
behavior, and observed concurrent actions. The browser fixture covers a
sample of the accessibility contract. Hosted acceptance and real engineer
onboarding remain open.

## Database outage verification

The F-10 fixture interrupts the control plane's PostgreSQL connections over
TCP while a real Worker Agent and Node child are running. An independent
connection verifies that the durable lease does not renew. The Agent aborts
the child while the connection is down and completes the run with a new
attempt after PostgreSQL reconnects.

```sh
pnpm --filter @runtime/runner build
go test -v ./tests/integration -run '^TestWorkerStopsAndRecoversDuringDatabaseOutage$' -count=1
```
