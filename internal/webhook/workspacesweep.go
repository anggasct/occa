package webhook

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/anggasct/occa/internal/store"
)

type workspaceSweeper interface {
	SweepWorkspaces(ctx context.Context, roots []string) int
}

func (s *Server) bindWorkspace() {
	p, ok := s.workspaceResolver.(interface{ WorkspaceRetention() WorkspacePolicy })
	if ok {
		s.workspaceKeepTTL = p.WorkspaceRetention().KeepFailedTTL
	}
	m, ok := s.workspaceResolver.(interface{ SetStageRuns(stageRunLookup) })
	if !ok || s.stages == nil || s.stages.repo == nil {
		return
	}
	m.SetStageRuns(s.stages.repo)
}

func (s *Server) workspaceKeptUntil(run store.StageRun) int64 {
	if !snapshotLayout(run.WorkspacePath) || !snapshotRunEnded(run) || run.State == store.StageStateDone || run.EndedAt <= 0 || s.workspaceKeepTTL <= 0 {
		return 0
	}
	return run.EndedAt + int64(s.workspaceKeepTTL/time.Second)
}

func (s *Server) workspaceRoots() []string {
	var roots []string
	seen := map[string]bool{}
	for _, ep := range s.endpoints {
		path := strings.TrimSpace(ep.Workspace.Path)
		if path == "" || seen[path] {
			continue
		}
		seen[path] = true
		roots = append(roots, path)
	}
	return roots
}

func (s *Server) sweepWorkspaces(ctx context.Context) {
	sweeper, ok := s.workspaceResolver.(workspaceSweeper)
	if !ok || !s.workspaceSweepRunning.CompareAndSwap(false, true) {
		return
	}
	defer s.workspaceSweepRunning.Store(false)
	logWorkspaceSweep(sweeper.SweepWorkspaces(ctx, s.workspaceRoots()))
}

func (s *Server) sweepWorkspacesAfterRun() {
	sweeper, ok := s.workspaceResolver.(workspaceSweeper)
	if !ok || !s.workspaceSweepRunning.CompareAndSwap(false, true) {
		return
	}
	s.dispatchWG.Add(1)
	go func() {
		defer s.dispatchWG.Done()
		defer s.workspaceSweepRunning.Store(false)
		logWorkspaceSweep(sweeper.SweepWorkspaces(context.Background(), s.workspaceRoots()))
	}()
}

func logWorkspaceSweep(swept int) {
	if swept > 0 {
		slog.Info("webhook: workspaces swept", "swept", swept)
	}
}
