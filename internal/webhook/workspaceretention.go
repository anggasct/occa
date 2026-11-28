package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/anggasct/occa/internal/store"
)

type stageRunLookup interface {
	ListRunsByWorkspace(ctx context.Context, workspacePath string) ([]store.StageRun, error)
}

// An older resolver named review worktrees <branch slug>-<sha256>. The hash
// is what keeps a mutable worktree of a branch named review-… out of the sweep.
var legacyReviewWorktree = regexp.MustCompile(`^review-.+-[0-9a-f]{64}$`)

func (m *WorkspaceManager) SetStageRuns(runs stageRunLookup) {
	m.stageRuns = runs
}

func (m *WorkspaceManager) WorkspaceRetention() WorkspacePolicy {
	return WorkspacePolicy{IsolatedTTL: m.IsolatedTTL, ReviewTTL: m.ReviewTTL, KeepFailedTTL: m.KeepFailedTTL, MinFreeDisk: m.MinFreeDisk}
}

func snapshotLayout(path string) bool {
	return strings.Contains(filepath.ToSlash(filepath.Clean(path)), "/.occa-workspaces/")
}

func (m *WorkspaceManager) SweepWorkspaces(ctx context.Context, roots []string) int {
	for _, path := range roots {
		if root, err := m.resolveRepoRoot(ctx, path); err == nil {
			m.roots.Store(root, struct{}{})
		}
	}
	swept := 0
	m.roots.Range(func(key, _ any) bool {
		root := key.(string)
		swept += m.sweepSnapshots(ctx, root) + m.sweepLegacyWorktrees(ctx, root)
		return true
	})
	return swept
}

func (m *WorkspaceManager) sweepSnapshots(ctx context.Context, root string) int {
	dir := filepath.Join(root, ".occa-workspaces")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	swept := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		workspace := filepath.Join(dir, entry.Name())
		lock := m.lockFor(workspace)
		lock.Lock()
		remove, why, runID := m.snapshotVerdict(ctx, workspace, entry.Name())
		if !remove {
			lock.Unlock()
			continue
		}
		if err := m.removeIsolated(ctx, workspace); err != nil {
			slog.Warn("webhook: workspace sweep failed", "workspace", workspace, "reason", why, "error", err)
			lock.Unlock()
			continue
		}
		lock.Unlock()
		swept++
		slog.Info("webhook: workspace swept", "workspace", workspace, "reason", why, "stage_run_id", runID)
	}
	return swept
}

func (m *WorkspaceManager) snapshotVerdict(ctx context.Context, workspace, name string) (remove bool, why string, runID int64) {
	if _, leased := m.leases.Load(workspace); leased {
		return false, "", 0
	}
	if m.stageRuns != nil {
		runs, err := m.stageRuns.ListRunsByWorkspace(ctx, workspace)
		if err != nil {
			slog.Warn("webhook: workspace owner lookup failed", "workspace", workspace, "error", err)
			return false, "", 0
		}
		if len(runs) > 0 {
			return snapshotRunVerdict(runs, m.now().Unix(), m.KeepFailedTTL)
		}
	}
	meta, err := readIsolatedMetadata(workspace)
	if err != nil {
		// Without a readable sidecar only review- snapshots are known to be
		// occa's; anything else is left for an operator.
		return strings.HasPrefix(name, "review-"), "no owner on record", 0
	}
	return m.now().Unix() >= meta.ExpiresAt, "no run owns it", 0
}

// A blocked run is not terminal in the record — a retry or a skip still ends
// it — but its delivery is over, so for retention it counts as ended.
func snapshotRunEnded(run store.StageRun) bool {
	return run.State.Terminal() || run.State == store.StageStateBlocked
}

func snapshotRunVerdict(runs []store.StageRun, now int64, keepFailedTTL time.Duration) (remove bool, why string, runID int64) {
	for _, run := range runs {
		if !snapshotRunEnded(run) {
			return false, "", run.ID
		}
	}
	newest := runs[len(runs)-1]
	if newest.State == store.StageStateDone {
		return true, "run done", newest.ID
	}
	if newest.EndedAt <= 0 || keepFailedTTL <= 0 {
		return false, "", newest.ID
	}
	return now >= newest.EndedAt+int64(keepFailedTTL/time.Second), "retention over", newest.ID
}

func (m *WorkspaceManager) sweepLegacyWorktrees(ctx context.Context, root string) int {
	if m.stageRuns == nil || m.ReviewTTL <= 0 {
		return 0
	}
	dir := filepath.Join(root, ".worktree")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	swept := 0
	for _, entry := range entries {
		if !entry.IsDir() || !legacyReviewWorktree.MatchString(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil || m.now().Sub(info.ModTime()) < m.ReviewTTL {
			continue
		}
		worktree := filepath.Join(dir, entry.Name())
		lock := m.lockFor(worktree)
		lock.Lock()
		if _, leased := m.leases.Load(worktree); leased {
			lock.Unlock()
			continue
		}
		runs, err := m.stageRuns.ListRunsByWorkspace(ctx, worktree)
		if err != nil || len(runs) > 0 {
			lock.Unlock()
			continue
		}
		err = m.removeIsolated(ctx, worktree)
		lock.Unlock()
		if err != nil {
			slog.Warn("webhook: legacy review worktree sweep failed", "workspace", worktree, "error", err)
			continue
		}
		_ = os.Remove(worktree + ".key")
		swept++
		slog.Info("webhook: legacy review worktree swept", "workspace", worktree)
	}
	if swept > 0 {
		if _, err := m.runner.Run(ctx, root, "worktree", "prune"); err != nil {
			slog.Warn("webhook: legacy worktree prune failed", "root", root, "error", err)
		}
	}
	return swept
}

func (m *WorkspaceManager) checkDiskFloor(dir string) error {
	if m.MinFreeDisk <= 0 {
		return nil
	}
	free := m.FreeDisk
	if free == nil {
		free = freeDiskSpace
	}
	available, err := free(dir)
	if err != nil {
		return fmt.Errorf("%w: read free space of %s: %v", ErrWorkspaceUnavailable, dir, err)
	}
	if available >= m.MinFreeDisk {
		return nil
	}
	return fmt.Errorf("%w: %s has %s free, below the %s floor of workspace.min_free_disk; action: free disk space on %s or lower the floor",
		ErrWorkspaceDiskFloor, dir, humanDiskSpace(available), humanDiskSpace(m.MinFreeDisk), dir)
}

func freeDiskSpace(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}

func humanDiskSpace(size int64) string {
	switch {
	case size >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(size)/(1<<30))
	case size >= 1<<20:
		return fmt.Sprintf("%.0f MiB", float64(size)/(1<<20))
	default:
		return fmt.Sprintf("%d bytes", size)
	}
}
