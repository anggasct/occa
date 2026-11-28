package webhook

import (
	"strings"

	"github.com/anggasct/occa/internal/config"
)

type laneWorkspacePolicy struct {
	Type          string
	Mode          string
	RevisionKeyed bool
}

var laneWorkspacePolicies = map[string]laneWorkspacePolicy{
	"review": {
		Type:          config.WorkspaceTypeGit,
		Mode:          config.WorkspaceModeIsolated,
		RevisionKeyed: true,
	},
	"fix": {
		Type: config.WorkspaceTypeGit,
		Mode: config.WorkspaceModeMutable,
	},
	"merge": {
		Type: config.WorkspaceTypeNone,
	},
	"merged": {
		Type: config.WorkspaceTypeNone,
	},
}

func lanePolicyForWorkflow(workflow string) (laneWorkspacePolicy, bool) {
	policy, ok := laneWorkspacePolicies[strings.ToLower(strings.TrimSpace(workflow))]
	return policy, ok
}
