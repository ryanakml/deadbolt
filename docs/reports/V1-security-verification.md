# V1 security verification

Refs #47, REQ-SEC-01, INV-01, F-21, and F-27.

## Verified boundaries

| Boundary                     | Local evidence                                                                                                                                                                                          |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Tenant and environment scope | Failure Explorer lists only its caller's matches. Two tenants with real failed assignments cannot discover each other's deployments, workers, or payloads. The foreign environment is denied.           |
| PostgreSQL                   | The runtime role returns zero tenant rows without scope. Reusing the same pooled connection for a different organization preserves isolation.                                                           |
| API and Inspector            | Viewer responses exclude payloads, logs, and artifacts. Foreign SSE access is denied. Machine keys cannot decide approvals or resolve reconciliation cases.                                             |
| Human credentials            | OIDC validation, public CLI PKCE, session lifecycle, and CSRF and Origin checks passed.                                                                                                                 |
| Worker credentials           | Enrollment, session scope, revocation, and foreign environment rejection passed. Separate worker tests verify that missing secrets prevent task launch and secret values are redacted from diagnostics. |
| Outbound delivery            | The repository's outbound URL policy regression passed. Delivery remains separate from execution history.                                                                                               |
| Abuse                        | The environment create-run token bucket test passed. The capacity suite exercises per-environment attempts and bounded log ingestion.                                                                   |

Run the core suite against isolated Docker PostgreSQL.

```sh
go test -v ./tests/integration -run '^Test(FailureExplorerQueriesKeepForeignAssignmentsInvisible|MachineKeysCannotApproveOrReconcile|ViewerRoleLacksPayloadLogArtifactAndReceivesSanitizedMetadata|ConnectionPoolReuseF27|RLSFailsClosed|OIDCLoginAndSessionLifecycle|OIDCTokenVerificationNegativeCases|CSRFAndOriginEnforcement|PublicCLIOIDCExchangesPKCEForHumanBearer|WorkerRevocationAndDraining|WorkerGatewayAuthAndScopeBoundaries|WorkerEnrollmentLifecycle|EnrollmentTokenRejectsForeignEnvironment|RunInspectorCrossTenantStreamRejection|WebhookSSRFDefense|CreateRunTokenBucketRefillAndAdmission429)$' -count=1
go test ./internal/webhooks ./internal/worker
```

## Deployment controls and remaining release evidence

The repository pins base images for the control plane and PostgreSQL. The
control-plane runtime declares UID 10001. Staging Compose publishes only
loopback control-plane ports, leaves PostgreSQL and NATS on the private
network, and mounts no Docker socket into the application services. CI runs
the vulnerability and secret scans.

Hosted startup requires an explicit `DEADBOLT_WEBHOOK_ENCRYPTION_KEY`.
Promotion checks every running slot's key configuration and verifies the
current and previous ciphertext of every stored endpoint. The
[offline rewrap procedure](../runbooks/deployment-and-staging.md#webhook-wrapping-key-migration)
preserves signing secrets, revisions, and queued deliveries. The integration
test seeds an endpoint under the former implicit key, proves the candidate
key fails verification before rewrap, and verifies a previously queued
delivery at an HTTP receiver after rewrap.

```sh
go test -v ./tests/integration -run '^TestWebhookEncryptionKeyUpgradePreservesDelivery$' -count=1
```

| Remaining evidence                                                                                     | Owner and release condition                                                                                                                                                             |
| ------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Hosted secret manager, KMS envelope lifecycle, and rotation                                            | Staging and release owners under #43 and #49. Validate the actual key identifier, version, and access policy. Local AES-GCM and explicit key validation cover the application boundary. |
| Live OIDC, TLS, external sender and provider egress, isolated runtime mounts, and candidate image scan | Staging and release owners record the actual immutable candidate and live configuration under #43 and #49.                                                                              |
| Per-user abuse policy for public enrollment                                                            | Release owner verifies before public signup under #49. The local environment admission result covers the execution API.                                                                 |

Keep critical findings open until resolved or explicitly dispositioned by the
release owner with an owner, rationale, and expiry. See the [credential
compromise procedure](../runbooks/observability.md#credential-compromise).
