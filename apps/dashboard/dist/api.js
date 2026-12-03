export function formatEnvironmentLabel(env) {
    return `${env.projectName} / ${env.environmentName}`;
}
export function createEnvironmentSelection() {
    return { orgId: null, catalog: [], selectedEnvironmentId: null };
}
export function setSelectionOrganization(sel, orgId) {
    if (sel.orgId !== orgId) {
        sel.orgId = orgId;
        sel.catalog = [];
        sel.selectedEnvironmentId = null;
    }
}
export function setSelectionCatalog(sel, catalog) {
    sel.catalog = [...catalog];
    if (sel.selectedEnvironmentId &&
        catalog.some((e) => e.environmentId === sel.selectedEnvironmentId)) {
        return sel.selectedEnvironmentId;
    }
    sel.selectedEnvironmentId =
        catalog.length > 0 ? catalog[0].environmentId : null;
    return sel.selectedEnvironmentId;
}
export function selectEnvironment(sel, envId) {
    if (!envId) {
        sel.selectedEnvironmentId = null;
        return null;
    }
    if (sel.catalog.some((e) => e.environmentId === envId)) {
        sel.selectedEnvironmentId = envId;
        return envId;
    }
    return sel.selectedEnvironmentId;
}
export function getSelectedEnvironmentId(sel) {
    return sel.selectedEnvironmentId;
}
// apiFetch keeps every dashboard request on same-origin cookies explicitly.
// The dashboard never handles bearer tokens; authentication is the HttpOnly
// BFF session cookie.
export async function apiFetch(input, init = {}) {
    return fetch(input, { credentials: "same-origin", ...init });
}
export function isUnauthorized(err) {
    return err instanceof Error && err.message.includes("HTTP 401");
}
export function isConflict(err) {
    return err instanceof Error && err.message.includes("HTTP 409");
}
// newIdempotencyKey mints a unique command key for one user decision. The
// dialog keeps the key for the lifetime of its submission so a retry of the
// same ambiguous submit reuses the identity instead of forking commands.
export function newIdempotencyKey() {
    const cryptoObj = typeof crypto !== "undefined" ? crypto : undefined;
    if (cryptoObj && "randomUUID" in cryptoObj) {
        return cryptoObj.randomUUID();
    }
    return `resolve-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 14)}`;
}
// readCsrfToken reads the SPA-readable CSRF bootstrap cookie without ever
// touching the HttpOnly session value. Both hosted (__Host-) and local
// (non-secure) cookie names are accepted.
export function readCsrfToken() {
    if (typeof document === "undefined")
        return "";
    for (const part of document.cookie.split(";")) {
        const [rawName, ...rest] = part.trim().split("=");
        const name = rawName.trim();
        if (name === "__Host-csrf_token" || name === "deadbolt_local_csrf") {
            return decodeURIComponent(rest.join("=").trim());
        }
    }
    return "";
}
export class DashboardApiClient {
    baseUrl;
    constructor(baseUrl = "") {
        this.baseUrl = baseUrl.replace(/\/$/, "");
    }
    // getSession returns the current BFF session, or null when the browser is
    // unauthenticated. Other failures are thrown for the bootstrap to render.
    async getSession() {
        const res = await apiFetch(`${this.baseUrl}/api/auth/session`);
        if (res.status === 401)
            return null;
        if (!res.ok) {
            throw new Error(`Failed to get session (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // switchOrganization establishes the session's active organization. The
    // server rotates session cookies; CSRF rules still apply.
    async switchOrganization(orgId) {
        const res = await apiFetch(`${this.baseUrl}/api/auth/switch-org`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
            },
            body: JSON.stringify({ organization_id: orgId }),
        });
        if (!res.ok) {
            throw new Error(`Failed to switch organization (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    async getEnvironmentUsage(environmentId) {
        const res = await apiFetch(`${this.baseUrl}/v1/environments/${encodeURIComponent(environmentId)}/usage`);
        if (!res.ok) {
            throw new Error(`Usage could not be loaded (HTTP ${res.status}).`);
        }
        return res.json();
    }
    async listRuns(environment, cursor, limit = 25, filters) {
        // environment MUST be the canonical environment UUID. Bare names that
        // exist in several projects are ambiguous and rejected server-side.
        const params = new URLSearchParams(filters);
        params.set("environment", environment);
        if (cursor)
            params.set("cursor", cursor);
        if (limit)
            params.set("limit", String(limit));
        const res = await apiFetch(`${this.baseUrl}/v1/runs?${params.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list runs (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    async getRun(runId) {
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}`);
        if (!res.ok) {
            throw new Error(`Failed to get run (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    async listWorkers(environment, cursor, limit = 25) {
        // environment MUST be the canonical environment UUID (see listRuns).
        const params = new URLSearchParams({ environment });
        if (cursor)
            params.set("cursor", cursor);
        if (limit)
            params.set("limit", String(limit));
        const res = await apiFetch(`${this.baseUrl}/v1/workers?${params.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list workers (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    async getRunEvents(runId, cursor, limit = 50) {
        const params = new URLSearchParams();
        if (cursor !== undefined && cursor !== null) {
            params.set("cursor", String(cursor));
        }
        if (limit) {
            params.set("limit", String(limit));
        }
        const q = params.toString() ? `?${params.toString()}` : "";
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}/events${q}`);
        if (!res.ok) {
            throw new Error(`Failed to get run events (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    async getRunLogs(runId, stepId, attemptId, cursor, limit = 50) {
        const params = new URLSearchParams();
        if (stepId)
            params.set("stepId", stepId);
        if (attemptId)
            params.set("attemptId", attemptId);
        if (cursor)
            params.set("cursor", cursor);
        if (limit)
            params.set("limit", String(limit));
        const q = params.toString() ? `?${params.toString()}` : "";
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}/logs${q}`);
        if (!res.ok) {
            throw new Error(`Failed to get run logs (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // resolveReconciliationCase submits one audited human decision for an
    // unknown-outcome hold. The caller binds the expectedRevision read from
    // the snapshot; a 409 means the case changed and the dialog must refresh
    // instead of retrying blindly. Every decision carries an Idempotency-Key:
    // pass the dialog's key so an ambiguous resubmit reuses the same command
    // identity instead of creating a second decision.
    async resolveReconciliationCase(caseId, body, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/reconciliation-cases/${encodeURIComponent(caseId)}/resolve`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify(body),
        });
        if (!res.ok) {
            throw new Error(`Failed to resolve case (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // listApprovals returns the approvals inbox for the selected environment so an
    // operator can see every pending decision without hunting for it per run.
    async listApprovals(environmentId, status) {
        const q = new URLSearchParams({ environment: environmentId });
        if (status)
            q.set("status", status);
        const res = await apiFetch(`${this.baseUrl}/v1/approvals?${q.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list approvals (HTTP ${res.status}): ${res.statusText}`);
        }
        const body = (await res.json());
        return body.items ?? [];
    }
    // decideApproval commits one human approve/reject decision.
    //
    // Both outcomes are successful: the node's job was to collect a valid
    // decision, and a rejection is a business result rather than a failure. The
    // caller binds expectedRevision, so a 409 means someone else already acted
    // and the dialog must refresh instead of retrying blindly. Repeating the same
    // decision is idempotent.
    async decideApproval(approvalId, decision, expectedRevision, comment, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/approvals/${encodeURIComponent(approvalId)}/decision`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({
                decision,
                expectedRevision,
                ...(comment ? { comment } : {}),
            }),
        });
        if (!res.ok) {
            throw new Error(`Failed to decide approval (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // cancelRun requests durable cancellation. The caller binds the revision
    // read from the snapshot; a 409 means the run changed and the dialog must
    // refresh instead of retrying blindly. Cancelling never rolls back
    // external side effects already performed.
    async cancelRun(runId, expectedRevision, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}/cancel`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expectedRevision }),
        });
        if (!res.ok) {
            throw new Error(`Failed to cancel run (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // pauseRun requests durable pause. The caller binds expectedRevision;
    // a 409 means the run changed and the dialog must refresh instead of retrying blindly.
    async pauseRun(runId, expectedRevision, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}/pause`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expectedRevision }),
        });
        if (!res.ok) {
            throw new Error(`Failed to pause run (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // resumeRun resumes a paused or pausing run.
    async resumeRun(runId, expectedRevision, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}/resume`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expectedRevision }),
        });
        if (!res.ok) {
            throw new Error(`Failed to resume run (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // rerunRun creates a new run from an existing run.
    async rerunRun(runId, options, idempotencyKey) {
        const body = {};
        if (options.deploymentId !== undefined) {
            body.deploymentId = options.deploymentId;
        }
        if (options.input !== undefined) {
            body.input = options.input;
        }
        const res = await apiFetch(`${this.baseUrl}/v1/runs/${encodeURIComponent(runId)}/rerun`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify(body),
        });
        if (!res.ok) {
            throw new Error(`Failed to rerun run (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // drainWorker requests graceful drain of an active worker.
    async drainWorker(workerId, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/workers/${encodeURIComponent(workerId)}/drain`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
        });
        if (!res.ok) {
            throw new Error(`Failed to drain worker (HTTP ${res.status}): ${res.statusText}`);
        }
    }
    // revokeWorker immediately revokes a worker and its sessions.
    async revokeWorker(workerId, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/workers/${encodeURIComponent(workerId)}/revoke`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
        });
        if (!res.ok) {
            throw new Error(`Failed to revoke worker (HTTP ${res.status}): ${res.statusText}`);
        }
    }
    // listDeployments lists registered deployments for the environment.
    async listDeployments(environmentId, limit, cursor) {
        const params = new URLSearchParams({ environment: environmentId });
        if (limit)
            params.set("limit", String(limit));
        if (cursor)
            params.set("cursor", cursor);
        const res = await apiFetch(`${this.baseUrl}/v1/deployments?${params.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list deployments (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // deleteDeployment deletes an unreferenced deployment registration.
    async deleteDeployment(environmentId, deploymentId, idempotencyKey) {
        const params = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/deployments/${encodeURIComponent(deploymentId)}?${params.toString()}`, {
            method: "DELETE",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
        });
        if (!res.ok) {
            throw new Error(`Failed to delete deployment (HTTP ${res.status}): ${res.statusText}`);
        }
    }
    // listWorkflows lists workflow channels and active deployments.
    async listWorkflows(environmentId, limit, cursor) {
        const params = new URLSearchParams({ environment: environmentId });
        if (limit)
            params.set("limit", String(limit));
        if (cursor)
            params.set("cursor", cursor);
        const res = await apiFetch(`${this.baseUrl}/v1/workflows?${params.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list workflows (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // activateWorkflow activates or rolls back a workflow deployment.
    async activateWorkflow(environmentId, workflowName, deploymentId, expectedRevision, allowSingleWorker, idempotencyKey) {
        const params = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/workflows/${encodeURIComponent(workflowName)}/activate?${params.toString()}`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({
                deploymentId,
                expectedRevision,
                allowSingleWorker: allowSingleWorker ?? false,
            }),
        });
        if (!res.ok) {
            throw new Error(`Failed to activate workflow deployment (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // listSchedules returns the schedule definitions for the selected
    // environment. The backend requires the schedules:write capability; a 403
    // means the identity lacks it and the dashboard renders a capability
    // notice instead of schedule CTAs.
    async listSchedules(environmentId) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/schedules?${q.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list schedules (HTTP ${res.status}): ${res.statusText}`);
        }
        const body = (await res.json());
        return body.items ?? [];
    }
    // createSchedule creates one schedule definition in the selected
    // environment. The caller passes the dialog's Idempotency-Key so an
    // ambiguous resubmit reuses the same command identity.
    async createSchedule(environmentId, body, idempotencyKey) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/schedules?${q.toString()}`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify(body),
        });
        if (!res.ok) {
            throw new Error(`Failed to create schedule (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // updateSchedule replaces the configuration of one schedule definition.
    // The caller binds expectedRevision read from the list; a 409 means the
    // schedule changed and the dialog must refresh instead of retrying
    // blindly.
    async updateSchedule(scheduleId, environmentId, expectedRevision, configuration, idempotencyKey) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/schedules/${encodeURIComponent(scheduleId)}?${q.toString()}`, {
            method: "PATCH",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expectedRevision, configuration }),
        });
        if (!res.ok) {
            throw new Error(`Failed to update schedule (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // deleteSchedule removes one schedule definition. The server needs no body;
    // an empty object is sent with the standard mutation headers so CSRF and
    // idempotency handling stay uniform with the other schedule mutations.
    async deleteSchedule(scheduleId, environmentId, idempotencyKey) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/schedules/${encodeURIComponent(scheduleId)}?${q.toString()}`, {
            method: "DELETE",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({}),
        });
        if (!res.ok) {
            throw new Error(`Failed to delete schedule (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // pauseSchedule pauses one schedule definition. A 409 with code
    // INVALID_SCHEDULE_STATE means the schedule is already paused; a 409 with
    // REVISION_CONFLICT means the revision moved. Both refresh in-dialog.
    async pauseSchedule(scheduleId, environmentId, expectedRevision, idempotencyKey) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/schedules/${encodeURIComponent(scheduleId)}/pause?${q.toString()}`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expectedRevision }),
        });
        if (!res.ok) {
            throw new Error(`Failed to pause schedule (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // resumeSchedule resumes a paused schedule definition.
    async resumeSchedule(scheduleId, environmentId, expectedRevision, idempotencyKey) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/schedules/${encodeURIComponent(scheduleId)}/resume?${q.toString()}`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expectedRevision }),
        });
        if (!res.ok) {
            throw new Error(`Failed to resume schedule (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // listScheduleOccurrences returns the decided slots of one schedule, newest
    // first, with keyset pagination. The dashboard renders skipped reasons
    // verbatim and never invents history client-side.
    async listScheduleOccurrences(scheduleId, environmentId, limit, cursor) {
        const q = new URLSearchParams({ environment: environmentId });
        if (limit)
            q.set("limit", String(limit));
        if (cursor)
            q.set("cursor", cursor);
        const res = await apiFetch(`${this.baseUrl}/v1/schedules/${encodeURIComponent(scheduleId)}/occurrences?${q.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list schedule occurrences (HTTP ${res.status}): ${res.statusText}`);
        }
        const body = (await res.json());
        return { items: body.items ?? [], nextCursor: body.nextCursor ?? null };
    }
    // listProjects discovers the active organization's projects through the
    // existing public tenant API using the BFF session cookie.
    async listProjects() {
        const res = await apiFetch(`${this.baseUrl}/v1/projects`);
        if (!res.ok) {
            throw new Error(`Failed to list projects (HTTP ${res.status}): ${res.statusText}`);
        }
        const data = (await res.json());
        return data.projects ?? [];
    }
    async requestProjectDeletion(projectId, runDisposition, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/projects/${encodeURIComponent(projectId)}/deletion`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey,
            },
            body: JSON.stringify({ runDisposition }),
        });
        if (!res.ok) {
            const body = (await res.json().catch(() => ({})));
            throw new Error(body.message ?? `Project deletion failed (HTTP ${res.status}).`);
        }
        return res.json();
    }
    // listProjectEnvironments lists one project's environments through the
    // existing public tenant API using the BFF session cookie.
    async listProjectEnvironments(projectId) {
        const res = await apiFetch(`${this.baseUrl}/v1/projects/${encodeURIComponent(projectId)}/environments`);
        if (!res.ok) {
            throw new Error(`Failed to list environments (HTTP ${res.status}): ${res.statusText}`);
        }
        const data = (await res.json());
        return data.environments ?? [];
    }
    // loadEnvironmentCatalog discovers every environment in the active
    // organization with project context. Callers MUST use environmentId as
    // the selector value and for runs/workers requests.
    async loadEnvironmentCatalog() {
        const projects = await this.listProjects();
        const catalog = [];
        for (const p of projects) {
            if (!p || !p.id)
                continue;
            const envs = await this.listProjectEnvironments(p.id);
            for (const e of envs) {
                if (!e || !e.id)
                    continue;
                catalog.push({
                    projectId: p.id,
                    projectName: p.name ?? p.id,
                    environmentId: e.id,
                    environmentName: e.name ?? e.id,
                });
            }
        }
        return catalog;
    }
    // listWebhookEndpoints lists webhook endpoints in the current environment.
    async listWebhookEndpoints(environmentId, limit, cursor) {
        const q = new URLSearchParams({ environment: environmentId });
        if (limit)
            q.set("limit", String(limit));
        if (cursor)
            q.set("cursor", cursor);
        const res = await apiFetch(`${this.baseUrl}/v1/webhook-endpoints?${q.toString()}`);
        if (!res.ok) {
            throw new Error(`Failed to list webhook endpoints (HTTP ${res.status}): ${res.statusText}`);
        }
        const body = (await res.json());
        return { items: body.items ?? [], nextCursor: body.nextCursor ?? null };
    }
    // createWebhookEndpoint registers a new webhook endpoint.
    async createWebhookEndpoint(environmentId, url, eventTypes, enabled = true) {
        const q = new URLSearchParams({ environment: environmentId });
        const res = await apiFetch(`${this.baseUrl}/v1/webhook-endpoints?${q.toString()}`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
            },
            body: JSON.stringify({ url, eventTypes, enabled }),
        });
        if (!res.ok) {
            throw new Error(`Failed to create webhook endpoint (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // updateWebhookEndpoint updates URL, enabled status, or rotates secret.
    async updateWebhookEndpoint(endpointId, expectedRevision, config, rotateSecret) {
        const res = await apiFetch(`${this.baseUrl}/v1/webhook-endpoints/${encodeURIComponent(endpointId)}`, {
            method: "PATCH",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
            },
            body: JSON.stringify({
                expectedRevision,
                configuration: config,
                rotateSecret: rotateSecret ?? false,
            }),
        });
        if (!res.ok) {
            throw new Error(`Failed to update webhook endpoint (HTTP ${res.status}): ${res.statusText}`);
        }
        return res.json();
    }
    // deleteWebhookEndpoint deletes a webhook endpoint.
    async deleteWebhookEndpoint(endpointId, expectedRevision) {
        const res = await apiFetch(`${this.baseUrl}/v1/webhook-endpoints/${encodeURIComponent(endpointId)}`, {
            method: "DELETE",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
            },
            body: JSON.stringify({ expectedRevision }),
        });
        if (!res.ok) {
            throw new Error(`Failed to delete webhook endpoint (HTTP ${res.status}): ${res.statusText}`);
        }
    }
    // listWebhookDeliveries lists deliveries for a specific endpoint.
    async listWebhookDeliveries(endpointId, limit, cursor) {
        const q = new URLSearchParams();
        if (limit)
            q.set("limit", String(limit));
        if (cursor)
            q.set("cursor", cursor);
        const qs = q.toString();
        const url = `${this.baseUrl}/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/deliveries${qs ? `?${qs}` : ""}`;
        const res = await apiFetch(url);
        if (!res.ok) {
            throw new Error(`Failed to list webhook deliveries (HTTP ${res.status}): ${res.statusText}`);
        }
        const body = (await res.json());
        return { items: body.items ?? [], nextCursor: body.nextCursor ?? null };
    }
    // redeliverWebhook re-enqueues a webhook delivery, optionally to an explicit new destination endpoint.
    async redeliverWebhook(deliveryId, newEndpointId) {
        const body = {};
        if (newEndpointId) {
            body.endpointId = newEndpointId;
        }
        const res = await apiFetch(`${this.baseUrl}/v1/webhook-deliveries/${encodeURIComponent(deliveryId)}/redeliver`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
            },
            body: JSON.stringify(body),
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to redeliver webhook");
            throw new Error(errMsg);
        }
        return res.json();
    }
    // listMembers lists all members of an organization.
    async listMembers(orgId) {
        const res = await apiFetch(`${this.baseUrl}/v1/organizations/${encodeURIComponent(orgId)}/members`);
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to list members");
            throw new Error(errMsg);
        }
        const body = (await res.json());
        return body.members ?? [];
    }
    // addMember adds a new member to an organization.
    async addMember(orgId, userId, role, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/organizations/${encodeURIComponent(orgId)}/members`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ userId, role }),
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to add member");
            throw new Error(errMsg);
        }
        return res.json();
    }
    // updateMemberRole updates a member's role.
    async updateMemberRole(orgId, userId, role, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/organizations/${encodeURIComponent(orgId)}/members/${encodeURIComponent(userId)}`, {
            method: "PATCH",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ role }),
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to update member role");
            throw new Error(errMsg);
        }
    }
    // updateMemberStatus updates a member's status (ACTIVE / SUSPENDED).
    async updateMemberStatus(orgId, userId, status, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/organizations/${encodeURIComponent(orgId)}/members/${encodeURIComponent(userId)}/status`, {
            method: "PATCH",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ status }),
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to update member status");
            throw new Error(errMsg);
        }
    }
    // removeMember removes a member from an organization.
    async removeMember(orgId, userId, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/organizations/${encodeURIComponent(orgId)}/members/${encodeURIComponent(userId)}`, {
            method: "DELETE",
            headers: {
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to remove member");
            throw new Error(errMsg);
        }
    }
    // listApiKeys lists all API keys for an environment.
    async listApiKeys(envId) {
        const res = await apiFetch(`${this.baseUrl}/v1/environments/${encodeURIComponent(envId)}/api-keys`);
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to list API keys");
            throw new Error(errMsg);
        }
        const body = (await res.json());
        return body.api_keys ?? [];
    }
    // createApiKey creates a new machine API key for an environment.
    async createApiKey(envId, capabilities, expiryDays = 90, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/environments/${encodeURIComponent(envId)}/api-keys`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ capabilities, expiry_days: expiryDays }),
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to create API key");
            throw new Error(errMsg);
        }
        return res.json();
    }
    // rotateApiKey rotates an existing API key, revoking the old one and returning a new plaintext secret.
    async rotateApiKey(keyId, expiryDays = 90, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/api-keys/${encodeURIComponent(keyId)}/rotate`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
            body: JSON.stringify({ expiry_days: expiryDays }),
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to rotate API key");
            throw new Error(errMsg);
        }
        return res.json();
    }
    // revokeApiKey revokes an existing API key immediately.
    async revokeApiKey(keyId, idempotencyKey) {
        const res = await apiFetch(`${this.baseUrl}/v1/api-keys/${encodeURIComponent(keyId)}`, {
            method: "DELETE",
            headers: {
                "X-CSRF-Token": readCsrfToken(),
                "Idempotency-Key": idempotencyKey ?? newIdempotencyKey(),
            },
        });
        if (!res.ok) {
            const errMsg = await extractErrorMessage(res, "Failed to revoke API key");
            throw new Error(errMsg);
        }
    }
}
async function extractErrorMessage(res, defaultPrefix) {
    try {
        const data = (await res.json());
        if (data && typeof data.message === "string" && data.message.length > 0) {
            return data.message;
        }
        if (data && typeof data.code === "string" && data.code.length > 0) {
            return data.code;
        }
    }
    catch {
        // fallback
    }
    return `${defaultPrefix} (HTTP ${res.status}): ${res.statusText}`;
}
//# sourceMappingURL=api.js.map