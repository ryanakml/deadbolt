# Deadbolt — Agent Operating Manual (`AGENTS.md`)

This file is the persistent source of truth for any AI coding agent (Codex, Antigravity, etc.) working on `Ryanakml/Deadbolt`.

---

## 1. Source of Truth & Current Baseline

- **Architecture & Spec:** Read `docs/blueprint.md` (do **not** look for `raw_idea_plan.md`; `docs/blueprint.md` is the in-repo specification).
- **Roadmap:** GitHub Issues & Milestones (`M5` → `M6`). Always check `gh issue list --state open` and respect each issue's `Dependencies and execution order` section before starting.
- **Core Invariants (Never Violate):**
  - **No ownerless organizations:** Last-owner protection must hold across demotion, suspension, and deletion.
  - **Machine keys:** Strictly forbidden from holding `approvals:decide` or `runs:reconcile`.
  - **Viewer role:** Lacks `payload:read` (no raw payloads, logs, or artifacts; sanitize Inspector & SSE).
  - **Migrations:** Forward-only, additive, compatible. Enforce RLS (`ENABLE` + `FORCE ROW LEVEL SECURITY`) and grant `deadbolt_migrator` / `deadbolt_runtime` / `deadbolt_system` consistently with existing migrations.
  - **No mock-only passes or invented evidence:** Never fake staging checks, capacity numbers, or human onboarding observations.

---

## 2. Database & Local Test Environment Bootstrap

Integration tests in `tests/integration/` require a **real PostgreSQL** instance (unavailable Docker is **not** a pass).

Before writing or running tests in a fresh clone:

1. Inspect `docker-compose.yml`, `package.json`, `.github/workflows/`, and `tests/integration/` (e.g., `tenant_test.go`) to confirm the exact Postgres/NATS service names, ports, and `DATABASE_URL` / test env vars used by CI.
2. Start backing services with Docker Compose and verify PostgreSQL is healthy before running `go test ./tests/integration/...`.
3. **Never** run destructive DB resets against shared/staging hosts; only use isolated local Docker/test databases.

---

## 3. Critical Repo Gotchas (Learned from Prior Issues)

1. **`Idempotency-Key` Required on All HTTP Mutations:**
   - `RequireOrgScope` (`internal/tenant/http.go`) requires the `Idempotency-Key` header on all non-`GET` requests (`POST`, `PATCH`, `DELETE`). Missing it returns `400 MISSING_IDEMPOTENCY_KEY`.
2. **Canonical Role & Status Casing:**
   - Roles are **TitleCase**: `"Viewer"`, `"Developer"`, `"Operator"`, `"Admin"`, `"Owner"`.
   - Member statuses are **UPPERCASE**: `"ACTIVE"`, `"SUSPENDED"`.
   - Wrong casing returns `400 INVALID_ROLE` / `400 INVALID_STATUS`.
3. **Service-Layer `AuditContext`:**
   - Direct Go calls to mutating service methods (e.g., `CreateAPIKey`) require a valid `tenant.AuditContext`; otherwise they fail with `AUDIT_REQUIRED`.
4. **Schema Version Parity Assertion:**
   - `TestControlPlaneProductionMuxWiring` in `tests/integration/tenant_test.go` asserts `migrator.LatestSchemaVersion`. **Every time you add a new SQL migration**, update that expected version number in `tenant_test.go`.
5. **Gitleaks Full-History Secret Scanning:**
   - CI runs Gitleaks with `--log-opts="--all"`. Any test fixture containing API-key-like strings will fail CI unless registered in `.gitleaksignore` (`<commit>:<file>:<rule>:<line>`). Avoid committing secret-shaped strings without verifying Gitleaks.
6. **Formatting (`gofmt`):**
   - CI fails if `gofmt -l contracts internal tests` outputs any file. Always run `gofmt -w` before committing.

---

## 4. Mandatory Pre-PR Verification Gate

Run **all** of the following locally before opening or updating a PR:

```bash
gofmt -l contracts internal tests
pnpm check:config && pnpm lint && pnpm typecheck && pnpm test
go vet ./... && pnpm check:contracts && pnpm check:parity
node scripts/check-candidates.mjs && go mod verify
```

Plus the relevant PostgreSQL integration tests in `tests/integration/...`.

---

## 5. Autonomous vs. Human-Blocked Issues

Do **not** stall or fabricate results on human-dependent issues. If an issue requires human action:

1. Prepare any code/scripts/checklists that _can_ be done offline.
2. Post a concise comment on the GitHub issue listing the **exact inputs/actions** needed from Ryan.
3. Add the label `blocked-on-human` to the issue.
4. Immediately move on to the next unblocked issue.

**Known Human-Gated Issues:**

- **#89** (Re-provision staging host): Requires AWS/EC2/DNS/SSH/GHCR credentials & spending approval.
- **#42** (SP-06 onboarding validation): Requires 3–5 real TypeScript engineers; AI may prepare docs/examples, not fake observations.
- **#43** (Gate M5) & **#49** (Gate M6): Require real hosted staging (#89) and final human release approval.

**100% Automatable Issues (Prioritize These First):**

- **#41** (Retention, metered usage, deletion-ledger recovery — `deletion_ledger` table already exists in `migrations/00024_disaster_recovery_controls.sql`).
- **M6 code & fault-test issues** (`#44`, `#45`, `#46`, `#47`, `#48` — check each issue's dependencies before starting).
