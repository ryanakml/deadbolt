import { Run, Worker, RunSnapshot, RunEventsResponse, TaskLogsResponse, ResolveReconciliationRequest, ResolveReconciliationResponse, Approval, Schedule, ScheduleOccurrence, WebhookEndpoint, WebhookDelivery, OrganizationMember, APIKeySummary, EnvironmentUsage, GeneratedKey } from "./types.js";
export interface ListRunsResponse {
    items: Run[];
    nextCursor?: string | null;
}
export interface ListWorkersResponse {
    items: Worker[];
    nextCursor?: string | null;
}
export interface AuthMembership {
    OrganizationID: string;
    OrganizationName: string;
    Role: string;
    Status: string;
}
export interface AuthSession {
    user: {
        id: string;
        email: string;
        name: string;
    };
    active_organization_id: string | null;
    memberships: AuthMembership[];
}
export interface SwitchOrgResponse {
    session_id: string;
    active_organization_id: string;
    csrf_token: string;
}
export interface ProjectSummary {
    id: string;
    name: string;
}
export interface EnvironmentSummary {
    id: string;
    name: string;
}
export interface CatalogEnvironment {
    projectId: string;
    projectName: string;
    environmentId: string;
    environmentName: string;
}
export declare function formatEnvironmentLabel(env: CatalogEnvironment): string;
export interface EnvironmentSelection {
    orgId: string | null;
    catalog: CatalogEnvironment[];
    selectedEnvironmentId: string | null;
}
export declare function createEnvironmentSelection(): EnvironmentSelection;
export declare function setSelectionOrganization(sel: EnvironmentSelection, orgId: string | null): void;
export declare function setSelectionCatalog(sel: EnvironmentSelection, catalog: CatalogEnvironment[]): string | null;
export declare function selectEnvironment(sel: EnvironmentSelection, envId: string | null): string | null;
export declare function getSelectedEnvironmentId(sel: EnvironmentSelection): string | null;
export declare function apiFetch(input: string, init?: RequestInit): Promise<Response>;
export declare function isUnauthorized(err: unknown): boolean;
export declare function isConflict(err: unknown): boolean;
export declare function newIdempotencyKey(): string;
export declare function readCsrfToken(): string;
export declare class DashboardApiClient {
    private baseUrl;
    constructor(baseUrl?: string);
    getSession(): Promise<AuthSession | null>;
    switchOrganization(orgId: string): Promise<SwitchOrgResponse>;
    getEnvironmentUsage(environmentId: string): Promise<EnvironmentUsage>;
    listRuns(environment: string, cursor?: string, limit?: number, filters?: URLSearchParams): Promise<ListRunsResponse>;
    getRun(runId: string): Promise<RunSnapshot>;
    listWorkers(environment: string, cursor?: string, limit?: number): Promise<ListWorkersResponse>;
    getRunEvents(runId: string, cursor?: number, limit?: number): Promise<RunEventsResponse>;
    getRunLogs(runId: string, stepId?: string, attemptId?: string, cursor?: string, limit?: number): Promise<TaskLogsResponse>;
    resolveReconciliationCase(caseId: string, body: ResolveReconciliationRequest, idempotencyKey?: string): Promise<ResolveReconciliationResponse>;
    listApprovals(environmentId: string, status?: "PENDING" | "APPROVED" | "REJECTED" | "EXPIRED" | "CANCELLED"): Promise<Approval[]>;
    decideApproval(approvalId: string, decision: "approved" | "rejected", expectedRevision: number, comment?: string, idempotencyKey?: string): Promise<{
        id: string;
        status: string;
        revision: number;
    }>;
    cancelRun(runId: string, expectedRevision: number, idempotencyKey?: string): Promise<Run>;
    pauseRun(runId: string, expectedRevision: number, idempotencyKey?: string): Promise<Run>;
    resumeRun(runId: string, expectedRevision: number, idempotencyKey?: string): Promise<Run>;
    rerunRun(runId: string, options: {
        deploymentId?: string;
        input?: unknown;
    }, idempotencyKey?: string): Promise<Run>;
    drainWorker(workerId: string, idempotencyKey?: string): Promise<void>;
    revokeWorker(workerId: string, idempotencyKey?: string): Promise<void>;
    listDeployments(environmentId: string, limit?: number, cursor?: string): Promise<{
        items: any[];
        nextCursor: string | null;
    }>;
    deleteDeployment(environmentId: string, deploymentId: string, idempotencyKey?: string): Promise<void>;
    listWorkflows(environmentId: string, limit?: number, cursor?: string): Promise<{
        items: any[];
        nextCursor: string | null;
    }>;
    activateWorkflow(environmentId: string, workflowName: string, deploymentId: string, expectedRevision: number, allowSingleWorker?: boolean, idempotencyKey?: string): Promise<any>;
    listSchedules(environmentId: string): Promise<Schedule[]>;
    createSchedule(environmentId: string, body: {
        workflow: string;
        cron: string;
        timezone: string;
        deploymentId?: string;
    }, idempotencyKey?: string): Promise<Schedule>;
    updateSchedule(scheduleId: string, environmentId: string, expectedRevision: number, configuration: {
        workflow: string;
        cron: string;
        timezone: string;
        deploymentId?: string;
    }, idempotencyKey?: string): Promise<Schedule>;
    deleteSchedule(scheduleId: string, environmentId: string, idempotencyKey?: string): Promise<{
        deleted: boolean;
        id: string;
    }>;
    pauseSchedule(scheduleId: string, environmentId: string, expectedRevision: number, idempotencyKey?: string): Promise<Schedule>;
    resumeSchedule(scheduleId: string, environmentId: string, expectedRevision: number, idempotencyKey?: string): Promise<Schedule>;
    listScheduleOccurrences(scheduleId: string, environmentId: string, limit?: number, cursor?: string): Promise<{
        items: ScheduleOccurrence[];
        nextCursor?: string | null;
    }>;
    listProjects(): Promise<ProjectSummary[]>;
    requestProjectDeletion(projectId: string, runDisposition: "WAIT" | "CANCEL", idempotencyKey: string): Promise<{
        status: "PENDING" | "PURGED";
        purgeDueAt: string;
    }>;
    listProjectEnvironments(projectId: string): Promise<EnvironmentSummary[]>;
    loadEnvironmentCatalog(): Promise<CatalogEnvironment[]>;
    listWebhookEndpoints(environmentId: string, limit?: number, cursor?: string): Promise<{
        items: WebhookEndpoint[];
        nextCursor?: string | null;
    }>;
    createWebhookEndpoint(environmentId: string, url: string, eventTypes: string[], enabled?: boolean): Promise<WebhookEndpoint>;
    updateWebhookEndpoint(endpointId: string, expectedRevision: number, config?: {
        url?: string;
        enabled?: boolean;
        eventTypes?: string[];
    }, rotateSecret?: boolean): Promise<WebhookEndpoint>;
    deleteWebhookEndpoint(endpointId: string, expectedRevision: number): Promise<void>;
    listWebhookDeliveries(endpointId: string, limit?: number, cursor?: string): Promise<{
        items: WebhookDelivery[];
        nextCursor?: string | null;
    }>;
    redeliverWebhook(deliveryId: string, newEndpointId?: string): Promise<WebhookDelivery>;
    listMembers(orgId: string): Promise<OrganizationMember[]>;
    addMember(orgId: string, userId: string, role: string, idempotencyKey?: string): Promise<OrganizationMember>;
    updateMemberRole(orgId: string, userId: string, role: string, idempotencyKey?: string): Promise<void>;
    updateMemberStatus(orgId: string, userId: string, status: string, idempotencyKey?: string): Promise<void>;
    removeMember(orgId: string, userId: string, idempotencyKey?: string): Promise<void>;
    listApiKeys(envId: string): Promise<APIKeySummary[]>;
    createApiKey(envId: string, capabilities: string[], expiryDays?: number, idempotencyKey?: string): Promise<GeneratedKey>;
    rotateApiKey(keyId: string, expiryDays?: number, idempotencyKey?: string): Promise<GeneratedKey>;
    revokeApiKey(keyId: string, idempotencyKey?: string): Promise<void>;
}
//# sourceMappingURL=api.d.ts.map