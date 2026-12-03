import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline/promises";
import { stdin, stdout } from "node:process";

const origin = process.env.DEADBOLT_API_URL ?? "http://127.0.0.1:8080";

if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(origin)) {
  console.error(
    "Use a local Deadbolt URL in the form http://127.0.0.1:<port>.",
  );
  process.exit(1);
}

async function request(path, options = {}) {
  const response = await fetch(origin + path, {
    ...options,
    redirect: "error",
    signal: AbortSignal.timeout(10_000),
  });
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(
      `${path}: HTTP ${response.status} ${error.code ?? ""}`.trim(),
    );
  }
  return response;
}

async function review(runId) {
  if (!runId || !stdin.isTTY) {
    throw new Error(
      "Usage in an interactive terminal: node review.mjs <run-id>",
    );
  }

  // Match the synthetic identity bootstrapped by runtime dev.
  const login = await request("/api/auth/dev-login", {
    method: "POST",
    headers: { Origin: origin, "Content-Type": "application/json" },
    body: JSON.stringify({ email: "dev-admin@deadbolt.local" }),
  });
  const session = await login.json();
  if (
    session.mode !== "local-dev" ||
    !session.active_organization_id ||
    !session.csrf_token
  ) {
    throw new Error("Start runtime dev for this example before reviewing.");
  }
  const headers = {
    Cookie: login.headers
      .getSetCookie()
      .map((cookie) => cookie.split(";", 1)[0])
      .join("; "),
    Origin: origin,
    "X-CSRF-Token": session.csrf_token,
    "X-Organization-ID": session.active_organization_id,
  };
  const run = await (
    await request(`/v1/runs/${encodeURIComponent(runId)}`, { headers })
  ).json();
  if (run.workflowName !== "document-approval") {
    throw new Error("Select a run of the document-approval example.");
  }
  const approval = run.approvals.find(
    ({ nodeId, status }) => nodeId === "review" && status === "PENDING",
  );
  if (!approval) {
    throw new Error(
      "No pending review for this run. Check runtime runs inspect <run-id> --json.",
    );
  }

  console.log(approval.payload.question);
  console.log(approval.payload.brief);
  const prompt = createInterface({ input: stdin, output: stdout });
  const decision = await prompt
    .question("Type approved or rejected to record your decision: ")
    .finally(() => prompt.close());
  if (decision !== "approved" && decision !== "rejected") {
    throw new Error("Enter approved or rejected.");
  }

  const response = await request(
    `/v1/approvals/${encodeURIComponent(approval.id)}/decision`,
    {
      method: "POST",
      headers: {
        ...headers,
        "Content-Type": "application/json",
        "Idempotency-Key": randomUUID(),
      },
      body: JSON.stringify({ decision, expectedRevision: approval.revision }),
    },
  );
  const { status } = await response.json();
  console.log(`Review decision recorded: ${status}`);
}

try {
  await review(process.argv[2]);
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
