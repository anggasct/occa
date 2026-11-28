package webhook

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/store"
)

const (
	retentionItem      = "acme/widget#7"
	retentionNeighbour = "acme/widget#8"
	retentionKeep      = 24 * time.Hour
)

type lookupFailer struct{}

func (lookupFailer) ListRunsByWorkspace(context.Context, string) ([]store.StageRun, error) {
	return nil, errors.New("store down")
}

type lookupStub struct{ runs []store.StageRun }

func (l lookupStub) ListRunsByWorkspace(context.Context, string) ([]store.StageRun, error) {
	return l.runs, nil
}

func retentionHarness(t *testing.T, policy WorkspacePolicy) (*WorkspaceManager, store.StageRepo, string) {
	t.Helper()
	root := t.TempDir()
	initTestGitRepo(t, root)
	st, err := store.OpenWithDefaultWorkdir(filepath.Join(t.TempDir(), "webhook.db"), "")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if policy.IsolatedTTL <= 0 {
		policy.IsolatedTTL = time.Hour
	}
	if policy.ReviewTTL <= 0 {
		policy.ReviewTTL = time.Hour
	}
	if policy.KeepFailedTTL <= 0 {
		policy.KeepFailedTTL = retentionKeep
	}
	m := NewWorkspaceManager(policy)
	m.SetStageRuns(st.StageRepo())
	return m, st.StageRepo(), root
}

func reviewSnapshot(t *testing.T, m *WorkspaceManager, root string) *WorkspaceLease {
	t.Helper()
	req := gitEndpointRequest(WebhookExecutionKey{Repository: "testowner/myrepo", Branch: "main", HeadRevision: headRevision(t, root)}, config.WorkspaceModeIsolated)
	req.Path = root
	req.RevisionKeyed = true
	lease, err := m.ResolveWorkspace(context.Background(), req)
	if err != nil {
		t.Fatalf("ResolveWorkspace: %v", err)
	}
	t.Cleanup(func() { _ = lease.Release(context.Background()) })
	return lease
}

func recordRun(t *testing.T, repo store.StageRepo, item, workspace string) int64 {
	t.Helper()
	ctx := context.Background()
	number, _ := strconv.Atoi(item[strings.LastIndex(item, "#")+1:])
	if err := repo.UpsertWorkItem(ctx, store.WorkItem{ID: item, Repo: "acme/widget", Number: number}); err != nil {
		t.Fatalf("UpsertWorkItem: %v", err)
	}
	id, err := repo.StartRun(ctx, store.StageRunStart{WorkItemID: item, Stage: store.StageReview, TriggeredBy: "delivery:review/d1", WorkspacePath: workspace})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	return id
}

func release(t *testing.T, lease *WorkspaceLease) {
	t.Helper()
	if err := lease.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func endRun(t *testing.T, repo store.StageRepo, id int64, state store.StageState) {
	t.Helper()
	var err error
	if state == store.StageStateBlocked {
		err = repo.MarkBlocked(context.Background(), id, store.BlockerTimeout, "app restarted")
	} else {
		err = repo.EndRun(context.Background(), id, state, "ended in test")
	}
	if err != nil {
		t.Fatalf("end run %d as %s: %v", id, state, err)
	}
}

func exists(t *testing.T, path string) bool {
	t.Helper()
	_, err := os.Stat(path)
	if err == nil {
		return true
	}
	if !os.IsNotExist(err) {
		t.Fatalf("stat %s: %v", path, err)
	}
	return false
}

func sweepAt(m *WorkspaceManager, root string, at time.Time) int {
	m.Now = func() time.Time { return at }
	return m.SweepWorkspaces(context.Background(), []string{root})
}

func TestSweepRemovesTheWorkspaceOfADoneRun(t *testing.T) {
	m, repo, root := retentionHarness(t, WorkspacePolicy{})
	lease := reviewSnapshot(t, m, root)
	endRun(t, repo, recordRun(t, repo, retentionItem, lease.Path), store.StageStateDone)
	release(t, lease)

	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, lease.Path) || exists(t, isolatedMetadataPath(lease.Path)) {
		t.Fatalf("a done run's workspace must go in one sweep: swept %d, exists %v", swept, exists(t, lease.Path))
	}
	if swept := sweepAt(m, root, time.Now()); swept != 0 {
		t.Fatalf("a second sweep must find nothing, swept %d", swept)
	}
}

func TestSweepKeepsANotDoneWorkspaceUntilRetentionEnds(t *testing.T) {
	for _, state := range []store.StageState{store.StageStateFailed, store.StageStateBlocked, store.StageStateCancelled, store.StageStateSkipped} {
		t.Run(string(state), func(t *testing.T) {
			m, repo, root := retentionHarness(t, WorkspacePolicy{})
			lease := reviewSnapshot(t, m, root)
			endRun(t, repo, recordRun(t, repo, retentionItem, lease.Path), state)
			release(t, lease)
			ended := time.Now()

			if swept := sweepAt(m, root, ended.Add(retentionKeep-time.Minute)); swept != 0 || !exists(t, lease.Path) {
				t.Fatalf("kept one minute short of retention: swept %d", swept)
			}
			if swept := sweepAt(m, root, ended.Add(retentionKeep+time.Minute)); swept != 1 || exists(t, lease.Path) {
				t.Fatalf("must go once retention ends: swept %d", swept)
			}
		})
	}
}

func TestSweepNeverRemovesALeasedWorkspace(t *testing.T) {
	m, repo, root := retentionHarness(t, WorkspacePolicy{})
	lease := reviewSnapshot(t, m, root)
	endRun(t, repo, recordRun(t, repo, retentionItem, lease.Path), store.StageStateDone)
	m.leases.Store(lease.Path, &workspaceLeaseEntry{Holder: "other-pr", Acquired: time.Now()})

	if swept := sweepAt(m, root, time.Now()); swept != 0 || !exists(t, lease.Path) {
		t.Fatalf("a workspace held by another delivery must stay: swept %d", swept)
	}
	m.leases.Delete(lease.Path)
	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, lease.Path) {
		t.Fatalf("must go once the other delivery released it: swept %d", swept)
	}
}

func TestSweepNeverRemovesTheWorkspaceOfARunningRun(t *testing.T) {
	m, repo, root := retentionHarness(t, WorkspacePolicy{})
	lease := reviewSnapshot(t, m, root)
	recordRun(t, repo, retentionItem, lease.Path)
	if err := lease.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}
	expired := isolatedMetadata{Owner: "occa", DeliveryID: "delivery-test", Revision: "x", CreatedAt: 1, ExpiresAt: 2}
	if err := writeIsolatedMetadata(lease.Path, expired); err != nil {
		t.Fatalf("rewrite metadata: %v", err)
	}

	if swept := sweepAt(m, root, time.Now().Add(48*time.Hour)); swept != 0 || !exists(t, lease.Path) {
		t.Fatalf("a run still open in the record owns its workspace, lease map empty as after a restart: swept %d", swept)
	}
}

func TestSweepWaitsForEveryRunOfASharedHead(t *testing.T) {
	m, repo, root := retentionHarness(t, WorkspacePolicy{})
	lease := reviewSnapshot(t, m, root)
	first := recordRun(t, repo, retentionItem, lease.Path)
	second := recordRun(t, repo, retentionNeighbour, lease.Path)
	endRun(t, repo, second, store.StageStateDone)
	release(t, lease)

	if swept := sweepAt(m, root, time.Now()); swept != 0 || !exists(t, lease.Path) {
		t.Fatalf("one of two reviews of a head is still running: swept %d", swept)
	}
	endRun(t, repo, first, store.StageStateFailed)
	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, lease.Path) {
		t.Fatalf("the newest run is done, so the head's workspace goes: swept %d", swept)
	}
}

func TestSweepKeepsAWorkspaceWhenTheOwnerLookupFails(t *testing.T) {
	m, repo, root := retentionHarness(t, WorkspacePolicy{})
	lease := reviewSnapshot(t, m, root)
	endRun(t, repo, recordRun(t, repo, retentionItem, lease.Path), store.StageStateDone)
	m.SetStageRuns(lookupFailer{})

	if swept := sweepAt(m, root, time.Now().Add(72*time.Hour)); swept != 0 || !exists(t, lease.Path) {
		t.Fatalf("an unreadable record must keep the workspace: swept %d", swept)
	}
}

func TestSweepRemovesAnOrphanByItsOwnTimer(t *testing.T) {
	m, _, root := retentionHarness(t, WorkspacePolicy{})
	lease := reviewSnapshot(t, m, root)
	release(t, lease)

	if swept := sweepAt(m, root, time.Now().Add(30*time.Minute)); swept != 0 || !exists(t, lease.Path) {
		t.Fatalf("a fresh snapshot no run names must stay: swept %d", swept)
	}
	if swept := sweepAt(m, root, time.Now().Add(2*time.Hour)); swept != 1 || exists(t, lease.Path) {
		t.Fatalf("an expired snapshot no run names must go: swept %d", swept)
	}
}

func TestSweepWithoutARecordFollowsTheSidecarTimer(t *testing.T) {
	m, _, root := retentionHarness(t, WorkspacePolicy{})
	m.SetStageRuns(nil)
	lease := reviewSnapshot(t, m, root)
	expired := isolatedMetadata{Owner: "occa", DeliveryID: "delivery-test", Revision: "x", CreatedAt: 1, ExpiresAt: 2}
	if err := writeIsolatedMetadata(lease.Path, expired); err != nil {
		t.Fatalf("rewrite metadata: %v", err)
	}

	if swept := sweepAt(m, root, time.Now()); swept != 0 || !exists(t, lease.Path) {
		t.Fatalf("an expired snapshot still leased must stay: swept %d", swept)
	}
	if err := lease.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, lease.Path) {
		t.Fatalf("an expired snapshot nobody owns must go: swept %d", swept)
	}
}

func TestSweepTreatsOnlyReviewSnapshotsAsOursWithoutASidecar(t *testing.T) {
	m, _, root := retentionHarness(t, WorkspacePolicy{})
	dir := filepath.Join(root, ".occa-workspaces")
	nameless := filepath.Join(dir, "review-nameless")
	foreign := filepath.Join(dir, "fix-branch-without-metadata")
	for _, path := range []string{nameless, foreign} {
		if err := os.MkdirAll(path, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
	}

	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, nameless) || !exists(t, foreign) {
		t.Fatalf("swept %d, nameless %v foreign %v", swept, exists(t, nameless), exists(t, foreign))
	}
}

func TestSweepRemovesAnExpiredSnapshotOfTheOlderLayout(t *testing.T) {
	m, _, root := retentionHarness(t, WorkspacePolicy{})
	workspace := filepath.Join(root, ".occa-workspaces", "fix-legacy-branch-2190146-deadbeef00")
	if err := os.MkdirAll(workspace, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	expired := isolatedMetadata{Owner: "occa", DeliveryID: "legacy", Revision: "2190146", CreatedAt: 1, ExpiresAt: 2}
	if err := writeIsolatedMetadata(workspace, expired); err != nil {
		t.Fatalf("write metadata: %v", err)
	}

	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, workspace) || exists(t, isolatedMetadataPath(workspace)) {
		t.Fatalf("an expired snapshot of the older layout must go with its sidecar: swept %d", swept)
	}
}

func TestSweepRemovesHashNamedLegacyReviewWorktrees(t *testing.T) {
	m, repo, root := retentionHarness(t, WorkspacePolicy{})
	hash := strings.Repeat("0123456789abcdef", 4)
	old := time.Now().Add(-72 * time.Hour)
	makeEntry := func(name string, mod time.Time) string {
		t.Helper()
		path := filepath.Join(root, ".worktree", name)
		if err := os.MkdirAll(path, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		if err := os.WriteFile(path+".key", []byte("key"), 0644); err != nil {
			t.Fatalf("write key: %v", err)
		}
		for _, p := range []string{path, path + ".key"} {
			if err := os.Chtimes(p, mod, mod); err != nil {
				t.Fatalf("chtimes %s: %v", p, err)
			}
		}
		return path
	}
	legacy := makeEntry("review-imp086-"+hash, old)
	mutable := makeEntry("review-login", old)
	fresh := makeEntry("review-fresh-"+hash, time.Now())
	otherLane := makeEntry("feat-x-"+hash, old)
	owned := makeEntry("review-owned-"+hash, old)
	recordRun(t, repo, retentionItem, owned)

	if swept := sweepAt(m, root, time.Now()); swept != 1 {
		t.Fatalf("swept %d, want only the unregistered old review worktree", swept)
	}
	for name, path := range map[string]string{"legacy": legacy, "mutable": mutable, "fresh": fresh, "other lane": otherLane, "owned": owned} {
		want := name != "legacy"
		if exists(t, path) != want || exists(t, path+".key") != want {
			t.Fatalf("%s worktree exists=%v key exists=%v, want %v", name, exists(t, path), exists(t, path+".key"), want)
		}
	}
}

func TestSweepLeavesTheLegacyLayoutAloneWithoutARecord(t *testing.T) {
	m, _, root := retentionHarness(t, WorkspacePolicy{})
	m.SetStageRuns(nil)
	path := filepath.Join(root, ".worktree", "review-imp086-"+strings.Repeat("0123456789abcdef", 4))
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	old := time.Now().Add(-72 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	if swept := sweepAt(m, root, time.Now()); swept != 0 || !exists(t, path) {
		t.Fatalf("without the record no worktree can be told unregistered: swept %d", swept)
	}
}

func TestSweepFindsARepositoryItHasNotSeen(t *testing.T) {
	m, _, root := retentionHarness(t, WorkspacePolicy{})
	workspace := filepath.Join(root, ".occa-workspaces", "review-nameless")
	if err := os.MkdirAll(workspace, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	m.roots = sync.Map{}

	if swept := sweepAt(m, root, time.Now()); swept != 1 || exists(t, workspace) {
		t.Fatalf("a configured root must be swept before any delivery resolved a workspace: swept %d", swept)
	}
}

func TestDiskFloorRefusesANewWorkspace(t *testing.T) {
	root := t.TempDir()
	initTestGitRepo(t, root)
	rev := headRevision(t, root)
	m := NewWorkspaceManager(WorkspacePolicy{IsolatedTTL: time.Hour, ReviewTTL: time.Hour, MinFreeDisk: 10 << 30})
	free := int64(1 << 30)
	m.FreeDisk = func(string) (int64, error) { return free, nil }
	review := gitEndpointRequest(WebhookExecutionKey{Repository: "testowner/myrepo", Branch: "main", HeadRevision: rev}, config.WorkspaceModeIsolated)
	review.Path = root
	review.RevisionKeyed = true
	runGit(t, root, "branch", "feat/fix")
	mutable := gitEndpointRequest(WebhookExecutionKey{Repository: "testowner/myrepo", Branch: "feat/fix"}, config.WorkspaceModeMutable)
	mutable.Path = root

	for name, req := range map[string]WorkspaceRequest{"review": review, "fix": mutable} {
		_, err := m.ResolveWorkspace(context.Background(), req)
		if !errors.Is(err, ErrWorkspaceDiskFloor) || IsWorkspaceRetryable(err) {
			t.Fatalf("%s below the floor: %v", name, err)
		}
		for _, want := range []string{"1.0 GiB free", "10.0 GiB floor", "action: free disk space on "} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("%s error %q must contain %q", name, err.Error(), want)
			}
		}
	}
	if entries, _ := os.ReadDir(filepath.Join(root, ".occa-workspaces")); len(entries) != 0 {
		t.Fatalf("a refused workspace must not be created: %v", entries)
	}
	if _, err := os.Stat(filepath.Join(root, ".worktree", "feat-fix")); !os.IsNotExist(err) {
		t.Fatalf("a refused mutable worktree must not be created: %v", err)
	}

	free = 20 << 30
	for name, req := range map[string]WorkspaceRequest{"review": review, "fix": mutable} {
		lease, err := m.ResolveWorkspace(context.Background(), req)
		if err != nil {
			t.Fatalf("%s with space again: %v", name, err)
		}
		if err := lease.Release(context.Background()); err != nil {
			t.Fatalf("%s release: %v", name, err)
		}
	}
}

func TestDiskFloorIsOffWhenUnset(t *testing.T) {
	m := NewWorkspaceManager(WorkspacePolicy{IsolatedTTL: time.Hour})
	m.FreeDisk = func(string) (int64, error) { return 0, errors.New("must not be consulted") }
	if err := m.checkDiskFloor(t.TempDir()); err != nil {
		t.Fatalf("checkDiskFloor without a floor: %v", err)
	}
}

func TestHumanDiskSpace(t *testing.T) {
	for size, want := range map[int64]string{5 << 30: "5.0 GiB", 900 << 20: "900 MiB", 512: "512 bytes"} {
		if got := humanDiskSpace(size); got != want {
			t.Fatalf("humanDiskSpace(%d) = %q, want %q", size, got, want)
		}
	}
}
