package webhook

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/store"
)

type countingSweeper struct {
	mu    sync.Mutex
	calls [][]string
}

func (c *countingSweeper) ResolveWorkspace(context.Context, WorkspaceRequest) (*WorkspaceLease, error) {
	return nil, nil
}

func (c *countingSweeper) SweepWorkspaces(_ context.Context, roots []string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, roots)
	return 0
}

func (c *countingSweeper) sweeps() [][]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]string(nil), c.calls...)
}

func TestReconcileTickSweepsEveryConfiguredRootOnce(t *testing.T) {
	review := prTestEndpoint("review", "/review", config.AutomationFull)
	review.Workspace = config.EndpointWorkspace{Type: config.WorkspaceTypeGit, Path: "/projects/one", Mode: config.WorkspaceModeIsolated}
	fix := prTestEndpoint("fix", "/fix", config.AutomationFull)
	fix.Workspace = config.EndpointWorkspace{Type: config.WorkspaceTypeGit, Path: "/projects/two", Mode: config.WorkspaceModeMutable}
	merge := prTestEndpoint("merge", "/merge", config.AutomationFull)
	merge.Workspace = review.Workspace
	sweeper := &countingSweeper{}
	srv, _, _ := newStageServer(t, func(*Server, int, *WebhookWorkContext) error { return nil }, review, fix, merge)
	srv.openPRs = (&fakeOpenPRs{prs: map[string][]openPR{}, fail: map[string]error{}}).list
	srv.retentionAge = 7 * 24 * time.Hour
	srv.SetWorkspaceResolver(sweeper)

	srv.reconcileOnce(context.Background())

	sweeps := sweeper.sweeps()
	if len(sweeps) != 1 {
		t.Fatalf("sweeps = %v, want exactly one", sweeps)
	}
	slices.Sort(sweeps[0])
	if strings.Join(sweeps[0], ",") != "/projects/one,/projects/two" {
		t.Fatalf("swept roots = %v, want /projects/one and /projects/two once each", sweeps[0])
	}
}

func TestASweepFollowsARunThatEndedDone(t *testing.T) {
	sweeper := &countingSweeper{}
	srv, _, _ := newStageServer(t, nil, prTestEndpoint("review", "/review", config.AutomationFull))
	srv.SetWorkspaceResolver(sweeper)

	srv.sweepWorkspacesAfterRun()

	waitForCondition(t, "sweep after the run", func() bool { return len(sweeper.sweeps()) == 1 })
}

func TestSweepCallsNeedASweeper(t *testing.T) {
	srv, _, _ := newStageServer(t, nil, prTestEndpoint("review", "/review", config.AutomationFull))
	srv.SetWorkspaceResolver(&recordingWorkspaceResolver{})

	srv.sweepWorkspaces(context.Background())
	srv.sweepWorkspacesAfterRun()
}

func TestBindingGivesTheSweeperTheRecordAndTheRetention(t *testing.T) {
	srv, _, _ := newStageServer(t, nil, prTestEndpoint("review", "/review", config.AutomationFull))
	m := NewWorkspaceManager(WorkspacePolicy{KeepFailedTTL: 6 * time.Hour})
	srv.SetWorkspaceResolver(m)
	if m.stageRuns == nil || srv.workspaceKeepTTL != 6*time.Hour {
		t.Fatalf("bound lookup = %v, retention = %v", m.stageRuns != nil, srv.workspaceKeepTTL)
	}

	srv.SetStageRepo(nil)
	unbound := NewWorkspaceManager(WorkspacePolicy{})
	srv.SetWorkspaceResolver(unbound)
	if unbound.stageRuns != nil {
		t.Fatal("a sweep was bound without a stage record")
	}
}

func TestWorkItemDetailReportsHowLongASnapshotIsKept(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	srv.SetWorkspaceResolver(NewWorkspaceManager(WorkspacePolicy{KeepFailedTTL: 6 * time.Hour}))
	ctx := context.Background()
	failed, held := seedInboxItem(t, st, 1), seedInboxItem(t, st, 2)
	onBranch, finished := seedInboxItem(t, st, 3), seedInboxItem(t, st, 4)
	paths := map[string]string{
		failed:   "/r/.occa-workspaces/review-abc-1",
		held:     "/r/.occa-workspaces/review-abc-2",
		onBranch: "/r/.worktree/feat-x",
		finished: "/r/.occa-workspaces/review-def-1",
	}
	ended := map[string]int64{}
	for _, item := range []string{failed, held, onBranch, finished} {
		runID, err := st.StageRepo().StartRun(ctx, store.StageRunStart{WorkItemID: item, Stage: store.StageReview, TriggeredBy: "delivery:review/d", WorkspacePath: paths[item]})
		if err != nil {
			t.Fatalf("start %s: %v", item, err)
		}
		if item == held {
			err = st.StageRepo().MarkBlocked(ctx, runID, store.BlockerTimeout, "app restarted")
		} else if item == finished {
			err = st.StageRepo().EndRun(ctx, runID, store.StageStateDone, "")
		} else {
			err = st.StageRepo().EndRun(ctx, runID, store.StageStateFailed, "model error")
		}
		if err != nil {
			t.Fatalf("end %s: %v", item, err)
		}
		run, err := st.StageRepo().LatestRun(ctx, item)
		if err != nil || run.EndedAt == 0 {
			t.Fatalf("latest run of %s = %+v, %v", item, run, err)
		}
		ended[item] = run.EndedAt
	}

	window := int64((6 * time.Hour) / time.Second)
	for item, want := range map[string]int64{failed: ended[failed] + window, held: ended[held] + window, onBranch: 0, finished: 0} {
		detail, err := srv.GetWorkItemDetail(ctx, item)
		if err != nil || len(detail.Stages) != 1 {
			t.Fatalf("detail of %s = %+v, %v", item, detail, err)
		}
		if got := detail.Stages[0].WorkspaceKeptUntil; got != want {
			t.Fatalf("%s kept until %d, want %d", item, got, want)
		}
	}
}

func waitForStageBlock(t *testing.T, st *store.SQLiteStore, prKey string) *store.StageRun {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if run, err := st.StageRepo().LatestBlockedRun(context.Background(), prKey); err == nil && run != nil {
			return run
		}
		time.Sleep(10 * time.Millisecond)
	}
	run, _ := st.StageRepo().LatestBlockedRun(context.Background(), prKey)
	t.Fatalf("blocked run of %s = %+v", prKey, run)
	return nil
}

func TestDiskFloorHandsOffAsQuotaExceeded(t *testing.T) {
	logs := captureServerLogs(t)
	c := newHandoffServer(t, fmt.Errorf("%w: /projects/widget/.worktree has 0.8 GiB free, below the 5.0 GiB floor of workspace.min_free_disk; action: free disk space on /projects/widget", ErrWorkspaceDiskFloor), PRStateOpen)
	c.post(t, "del-floor-1")
	waitForReceipt(t, c.st, store.WebhookStatusFailed)
	row := waitForBlocked(t, c.st, "acme/widget#7")
	if !strings.HasPrefix(row.BlockedReason, "fix could not create its workspace — disk below floor — operator action required: workspace disk floor: ") {
		t.Fatalf("blocked reason = %q", row.BlockedReason)
	}
	run := waitForStageBlock(t, c.st, "acme/widget#7")
	if run.BlockerCode != store.BlockerQuotaExceeded || run.Stage != store.StageFix {
		t.Fatalf("blocked run = %+v, want the fix stage blocked quota_exceeded", run)
	}
	waitForLog(t, logs, "webhook: PR handed off, workspace not usable")
	if n := len(c.rec.order); n != 0 {
		t.Fatalf("agent turns = %d, want 0", n)
	}
}
