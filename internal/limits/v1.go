// Package limits defines the platform's versioned V1 hard limits.
package limits

const (
	Version = "v1"

	WorkflowNodes                   = 200
	ConcurrentAttempts              = 50
	NonterminalRuns                 = 1000
	CreateRunsPerSecond             = 20
	CreateRunBurst                  = 40
	WorkerSessions                  = 50
	InlinePayloadBytes              = 256 << 10
	ArtifactObjectBytes             = 100 << 20
	EnvironmentArtifactStorageBytes = 10 << 30
	AttemptLogBytes                 = 1 << 20
	LogLineBytes                    = 16 << 10
	DefaultTaskAttempts             = 3
	TaskAttempts                    = 10
	ActiveSchedules                 = 100
	RunEvents                       = 20000
)
