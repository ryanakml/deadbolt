# Document approval

Draft a brief from a fictional paper bridge experiment, review it as a human,
and inspect what ran. The project uses the same `workflow.json`, `tasks.json`,
and JavaScript task entrypoints as `runtime init`. It has zero npm dependencies
and requires no task secrets.

```text
draft → review → route ┬─ approved → publish ─┐
                       └─ rejected → hold ───┴→ outcome
```

The publish task simulates publication with a worker log and a run output
containing the brief. All three tasks are deterministic and safe to retry. The
control plane stores the synthetic text as run input, task output, and review
payload, so use only the included fixture for this exercise.

## 1. Build against the local checkout

Use a disposable local Docker environment with the Deadbolt ports free
(`5432`, `4222`, `8222`, `9000`, and `8080`). Install the Go, Node.js, and
pnpm versions in [`.tool-versions`](../../../../.tool-versions), plus Docker
Compose and `jq`. Run the following from the repository root in a dedicated
terminal.

```sh
repo="$PWD"
go build -o "$repo/bin/runtime" ./cmd/runtime
pnpm install --frozen-lockfile --filter @runtime/runner
pnpm --filter @runtime/runner run build
export DEADBOLT_COMPOSE_FILE="$repo/deploy/compose/docker-compose.yml"
docker compose -f "$DEADBOLT_COMPOSE_FILE" --profile core build control-plane

export PATH="$repo/bin:$PATH"
export DEADBOLT_RUNNER_PATH="$repo/runner/node/dist/index.js"
export DEADBOLT_API_URL=http://127.0.0.1:8080
export DEADBOLT_CREDENTIALS_DIR="$(mktemp -d)"
unset DEADBOLT_API_KEY DEADBOLT_ORG_ID DEADBOLT_ENV DEADBOLT_PROJECT
printf 'Credentials directory for terminal 2: %s\n' "$DEADBOLT_CREDENTIALS_DIR"

cd "$repo/sdk/typescript/examples/document-approval"
runtime build --os linux
runtime dev
```

`runtime dev` migrates the disposable database, bootstraps the local project
and `development` environment, and starts two workers reading `./bundles`.
Keep it running. In terminal 2, start at the repository root, paste the
credentials directory printed in terminal 1, and register the manifest.

```sh
export PATH="$PWD/bin:$PATH"
export DEADBOLT_API_URL=http://127.0.0.1:8080
export DEADBOLT_CREDENTIALS_DIR='<directory printed by terminal 1>'
unset DEADBOLT_API_KEY DEADBOLT_ORG_ID DEADBOLT_ENV DEADBOLT_PROJECT
cd sdk/typescript/examples/document-approval

deployment_id=$(runtime deploy --manifest dist/manifest.json --json | jq -er '.id')
runtime worker list
runtime deployments activate "$deployment_id" --workflow document-approval
```

If activation reports `WORKER_PREFLIGHT_FAILED`, wait until both workers
appear in `runtime worker list --deployment-digest <bundle digest from build>`
as `COMPATIBLE`, then retry activation.

## 2. Reject a brief

```sh
run_id=$(runtime runs create --workflow document-approval --input @input.json --json | jq -er '.id')
runtime runs inspect "$run_id" --json
```

Repeat inspection until `review` is `WAITING` and the approval is `PENDING`.
The snapshot shows the draft in `approvals[0].payload.brief`, zero review
attempts, and a blocked `publish` step. Then open the interactive reviewer.

```sh
node review.mjs "$run_id"
```

Read the brief and type `rejected`. The helper uses a loopback-only local
human session for the identity bootstrapped by `runtime dev`. It submits your
decision and the observed approval revision through the
[approval API](../../../../docs/human-approvals.md#4-deciding-an-approval).

Repeat `runtime runs inspect "$run_id" --json` until the run is `SUCCEEDED`.
This check prints `true` when the rejection is recorded and publish never ran.

```sh
runtime runs inspect "$run_id" --json | jq -e '
  .status == "SUCCEEDED" and
  .approvals[0].status == "REJECTED" and
  any(.steps[]; .nodeId == "review" and .status == "SUCCEEDED") and
  any(.steps[]; .nodeId == "publish" and .status == "SKIPPED" and
    .waitReason == "BRANCH_NOT_SELECTED" and (.attempts | length) == 0) and
  .output.branch == "hold" and .output.value.published == false
'
```

`runtime logs "$run_id"` shows the hold message. The review step succeeded
because a valid human decision was recorded. The choice sent the brief to
`hold`.

## 3. Approve a fresh run

Repeat the create and inspect commands to get a new run ID. When the new
review is pending, run `node review.mjs "$run_id"` and type `approved`.
After the run succeeds, inspect it again. The approval is `APPROVED`,
`publish` is `SUCCEEDED`, `hold` is `SKIPPED`, and the final output has
`branch: "publish"` and `value.published: true`. The publish log reads
“Simulated publication of the research brief.”

Stop the workers with Ctrl+C in terminal 1, then run
`docker compose -f "$DEADBOLT_COMPOSE_FILE" --profile core down` to stop the
disposable stack while preserving its volumes.
