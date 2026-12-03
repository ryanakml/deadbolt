package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
)

func TestFailureExplorerQueriesKeepForeignAssignmentsInvisible(t *testing.T) {
	tc, api, orgA, envA, _ := setupWorkerIntegrationTest(t)
	defer tc.cleanup()
	defer api.Close()
	ctx := context.Background()

	owner, err := tenant.NewUUID()
	if err != nil {
		t.Fatal(err)
	}
	orgB, err := tc.service.CreateOrganization(ctx, owner, "Failure Explorer isolated tenant")
	if err != nil {
		t.Fatal(err)
	}
	project, err := tc.service.CreateProject(ctx, orgB.ID, "Failure Explorer project")
	if err != nil {
		t.Fatal(err)
	}
	envB, err := tc.service.CreateEnvironment(ctx, orgB.ID, project.ID, tenant.EnvStaging, 5)
	if err != nil {
		t.Fatal(err)
	}
	// Both callers can list their own runs but have no payload capability.
	keyA := bootstrapTestKey(t, tc.service, orgA, envA, []string{tenant.CapRunsRead})
	keyB := bootstrapTestKey(t, tc.service, orgB.ID, envB.ID, []string{tenant.CapRunsRead})

	finishRun := func(org, environment, suffix string) (string, string, string) {
		t.Helper()
		digest := "failure-isolation-" + suffix
		deployment := seedRetryDeployment(t, tc, org, environment, digest, safeManifest(1, 1000, 30000))
		session, _ := enrollExecutionWorker(t, tc, api, org, environment, suffix)
		run, _ := seedExecutionRun(t, tc, org, environment, deployment, "node-a")
		assignment := claimExecution(t, api, session, digest, "failure-isolation-claim-"+suffix)
		startNode(t, api, session, assignment.AttemptID, assignment.OwnershipEpoch)
		completeWithError(t, api, session, assignment, "PROVIDER_FAILURE", false, "NOT_APPLIED", "")
		return run, deployment, session.WorkerID
	}
	runA, deploymentA, workerA := finishRun(orgA, envA, "a")
	runB, deploymentB, workerB := finishRun(orgB.ID, envB.ID, "b")

	list := func(key *tenant.GeneratedKey, org, env, deployment, worker string, status int) execution.RunListResponseDTO {
		t.Helper()
		params := url.Values{
			"environment": {env}, "deploymentId": {deployment}, "workerId": {worker},
			"failedOnly": {"true"}, "reasonCode": {"PROVIDER_FAILURE"},
		}
		req, err := http.NewRequest(http.MethodGet, api.URL+"/v1/runs?"+params.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+key.PlaintextKey)
		req.Header.Set("X-Organization-ID", org)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != status {
			t.Fatalf("expected HTTP %d, got %d", status, res.StatusCode)
		}
		var page execution.RunListResponseDTO
		if status == http.StatusOK {
			var body json.RawMessage
			if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			for _, payloadKey := range []string{`"input"`, `"output"`, `"error"`, `"attempts"`} {
				if strings.Contains(string(body), payloadKey) {
					t.Fatalf("run list disclosed %s to caller without payload access", payloadKey)
				}
			}
			if err := json.Unmarshal(body, &page); err != nil {
				t.Fatal(err)
			}
		}
		return page
	}

	if page := list(keyA, orgA, envA, deploymentA, workerA, http.StatusOK); len(page.Items) != 1 || page.Items[0].ID != runA {
		t.Fatal("tenant A cannot see its own matching failure")
	}
	if page := list(keyB, orgB.ID, envB.ID, deploymentB, workerB, http.StatusOK); len(page.Items) != 1 || page.Items[0].ID != runB {
		t.Fatal("tenant B cannot see its own matching failure")
	}
	for _, filter := range [][2]string{{deploymentA, workerB}, {deploymentB, workerA}, {deploymentA, workerA}} {
		if page := list(keyB, orgB.ID, envB.ID, filter[0], filter[1], http.StatusOK); len(page.Items) != 0 || page.NextCursor != nil {
			t.Fatal("foreign assignment or deployment matched a tenant-scoped query")
		}
	}
	list(keyB, orgB.ID, envA, deploymentA, workerA, http.StatusForbidden)
}
