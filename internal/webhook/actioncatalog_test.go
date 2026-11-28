package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/store"
)

func TestChatActionCommandsMatchCatalog(t *testing.T) {
	got := strings.Join(ChatActionCommands(), ",")
	want := strings.Join([]string{
		"approve", "cancel", "clean", "fix-ci", "fix-review", "merge-now",
		"re-review", "rebind", "recheck", "reject", "retry", "retry-with", "skip", "unblock",
	}, ",")
	if got != want {
		t.Fatalf("chat action commands = %s, want %s", got, want)
	}
	for _, cmd := range ChatActionCommands() {
		if _, ok := actionSpecFor(actionChatCommands[cmd]); !ok {
			t.Fatalf("/%s maps to an action that is not in the catalog", cmd)
		}
		if !isOperatorCommand(cmd) {
			t.Fatalf("/%s is not an operator command", cmd)
		}
	}
	// /stop is the session command; aliases would only add unreachable names.
	for _, name := range []string{"stop", "skip-stage", "rereview", "nope"} {
		if isOperatorCommand(name) {
			t.Fatalf("%q must not be an operator command", name)
		}
	}
	for _, name := range []string{"queue", "status"} {
		if !isOperatorCommand(name) {
			t.Fatalf("%q must stay an operator command", name)
		}
	}
	if !ActionKnown(ActionRetry) || ActionKnown("nope") {
		t.Fatal("ActionKnown must answer for catalog actions only")
	}
}

func TestHandleOperatorCommandDeclinesStop(t *testing.T) {
	srv, _, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	_, handled, err := srv.HandleOperatorCommand(context.Background(), operatorMsg("thread-pr", "/stop"), "stop", "")
	if handled || err != nil {
		t.Fatalf("/stop handled=%v err=%v; the session stop owns it", handled, err)
	}
}

func TestChatMergeNowTakesTrailingConfirmation(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	seedActionWorkItem(t, st)
	rec := srv.tasks.Upsert("acme/widget", "feat/x", "root-1", "thread-pr", TaskClaimed)
	srv.tasks.LinkPRThread(actionTestPR, rec)

	// The typed confirmation is the closing token, so this one clears the
	// confirm gate and is refused later, on legality.
	reply, handled, err := srv.HandleOperatorCommand(context.Background(), operatorMsg("thread-pr", "/merge-now CI is green acme/widget#7"), "merge-now", "CI is green acme/widget#7")
	if err != nil || !handled || strings.Contains(reply, "to confirm") {
		t.Fatalf("trailing confirm: %q %v %v", reply, handled, err)
	}
	reply, handled, err = srv.HandleOperatorCommand(context.Background(), operatorMsg("thread-pr", "/merge-now acme/widget#7 CI is green"), "merge-now", "acme/widget#7 CI is green")
	if err != nil || !handled || !strings.Contains(reply, "Type acme/widget#7 to confirm merge_now.") {
		t.Fatalf("leading confirm: %q %v %v", reply, handled, err)
	}
}

func TestChatReasonMayStartWithANumber(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	seedActionWorkItem(t, st)
	rec := srv.tasks.Upsert("acme/widget", "feat/x", "root-1", "thread-pr", TaskClaimed)
	srv.tasks.LinkPRThread(actionTestPR, rec)
	for _, tc := range []struct{ arg, want, not string }{
		{"404 handler missing", "skip_stage needs a live or decided stage", "This thread tracks"},
		{"7 tests fail", "skip_stage needs a live or decided stage", "This thread tracks"},
		{"#7", "needs a reason", "This thread tracks"},
		{"8", "This thread tracks acme/widget#7", ""},
	} {
		reply, handled, err := srv.HandleOperatorCommand(context.Background(), operatorMsg("thread-pr", "/skip "+tc.arg), "skip", tc.arg)
		if err != nil || !handled || !strings.Contains(reply, tc.want) || (tc.not != "" && strings.Contains(reply, tc.not)) {
			t.Fatalf("/skip %q = %q %v %v; want %q without %q", tc.arg, reply, handled, err, tc.want, tc.not)
		}
	}
}

func TestFireActionReasonLimitIsOneRule(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	seedActionWorkItem(t, st)
	out, err := srv.FireAction(context.Background(), "owner", FireActionRequest{
		WorkItemID: actionTestPR, Action: ActionCleanWorkspace, Reason: strings.Repeat("r", maxActionReasonRunes+1),
	})
	if err != nil || out.Accepted || out.Code != refusalReasonRequired || !strings.Contains(out.Sentence, strconv.Itoa(maxActionReasonRunes)) {
		t.Fatalf("long reason = %+v %v", out, err)
	}
}

func seedInboxItem(t *testing.T, st *store.SQLiteStore, number int) string {
	t.Helper()
	id := fmt.Sprintf("acme/widget#%d", number)
	if err := st.StageRepo().UpsertWorkItem(context.Background(), store.WorkItem{
		ID: id, Repo: "acme/widget", Number: number, Kind: store.WorkItemPullRequest,
	}); err != nil {
		t.Fatalf("upsert work item %s: %v", id, err)
	}
	return id
}

func inboxIDs(rows []InboxRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.WorkItemID)
	}
	return out
}

func TestListInboxRanksAcrossEveryOpenItem(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ctx := context.Background()
	// The one item that needs an operator is also the oldest; sixty younger
	// items must not push it off the first page.
	stuck := seedInboxItem(t, st, 1)
	if _, err := st.StageRepo().StartBlockedRun(ctx, store.StageRunBlock{
		WorkItemID: stuck, Stage: store.StageReview, Code: store.BlockerRetriesExhausted, Detail: "review exhausted after 2/2 retries (model error) — operator action required",
	}); err != nil {
		t.Fatalf("blocked run: %v", err)
	}
	for n := 2; n <= 61; n++ {
		id := seedInboxItem(t, st, n)
		if _, err := st.StageRepo().StartRun(ctx, store.StageRunStart{WorkItemID: id, Stage: store.StageReview, TriggeredBy: "delivery:review/d"}); err != nil {
			t.Fatalf("start run %s: %v", id, err)
		}
	}
	rows, next, err := srv.ListInbox(ctx, "", 10, "")
	if err != nil || len(rows) != 10 || next != "10" {
		t.Fatalf("first page: rows=%d next=%q err=%v", len(rows), next, err)
	}
	if rows[0].WorkItemID != stuck || rows[0].State != string(store.StageStateBlocked) || rows[0].PrimaryAction != ActionRetry {
		t.Fatalf("first row = %+v, want the blocked %s with retry as its action", rows[0], stuck)
	}
	// A closed item never shows.
	closed := seedInboxItem(t, st, 62)
	if err := st.StageRepo().SetWorkItemState(ctx, closed, store.WorkItemDone); err != nil {
		t.Fatalf("close item: %v", err)
	}
	for offset := 0; ; offset += 10 {
		rows, next, err = srv.ListInbox(ctx, "", 10, fmt.Sprint(offset))
		if err != nil {
			t.Fatalf("page %d: %v", offset, err)
		}
		for _, id := range inboxIDs(rows) {
			if id == closed {
				t.Fatalf("closed item %s listed", closed)
			}
		}
		if next == "" {
			break
		}
	}
	// The repo filter stays on the item's repo.
	if rows, _, err = srv.ListInbox(ctx, "other/repo", 10, ""); err != nil || len(rows) != 0 {
		t.Fatalf("other repo: rows=%d err=%v", len(rows), err)
	}
}

func TestListInboxCursorWalksEveryItemOnce(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ctx := context.Background()
	for n := 1; n <= 25; n++ {
		id := seedInboxItem(t, st, n)
		if _, err := st.StageRepo().StartBlockedRun(ctx, store.StageRunBlock{WorkItemID: id, Stage: store.StageReview, Code: store.BlockerRetriesExhausted, Detail: "d"}); err != nil {
			t.Fatalf("blocked run: %v", err)
		}
	}
	seen := map[string]bool{}
	cursor, pages := "", 0
	for {
		rows, next, err := srv.ListInbox(ctx, "", 10, cursor)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		pages++
		for _, id := range inboxIDs(rows) {
			if seen[id] {
				t.Fatalf("%s listed twice", id)
			}
			seen[id] = true
		}
		if next == "" {
			if pages != 3 || len(rows) != 5 {
				t.Fatalf("pages=%d last rows=%d, want 3 pages ending in 5 rows", pages, len(rows))
			}
			break
		}
		cursor = next
	}
	if len(seen) != 25 {
		t.Fatalf("listed %d items, want 25", len(seen))
	}
}

func TestListInboxAgeCountsFromCreationBeforeAStart(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ctx := context.Background()
	preStart := seedInboxItem(t, st, 1)
	if _, err := st.StageRepo().StartBlockedRun(ctx, store.StageRunBlock{WorkItemID: preStart, Stage: store.StageReview, Code: store.BlockerWorkspaceDirty, Detail: "d"}); err != nil {
		t.Fatalf("blocked run: %v", err)
	}
	ended := seedInboxItem(t, st, 2)
	runID, err := st.StageRepo().StartRun(ctx, store.StageRunStart{WorkItemID: ended, Stage: store.StageReview, TriggeredBy: "delivery:review/d"})
	if err != nil {
		t.Fatalf("start run: %v", err)
	}
	if err := st.StageRepo().EndRun(ctx, runID, store.StageStateDone, "done"); err != nil {
		t.Fatalf("end run: %v", err)
	}
	// An open item no run has been recorded for yet still has a row.
	bare := seedInboxItem(t, st, 3)
	rows, _, err := srv.ListInbox(ctx, "", 50, "")
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	var bareRow *InboxRow
	for i := range rows {
		if rows[i].AgeSeconds < 0 || rows[i].AgeSeconds > 60 {
			t.Fatalf("%s age = %d, want the seconds since its row was written", rows[i].WorkItemID, rows[i].AgeSeconds)
		}
		if rows[i].WorkItemID == bare {
			bareRow = &rows[i]
		}
	}
	if bareRow == nil || bareRow.Stage != "" || bareRow.PrimaryAction != "" {
		t.Fatalf("item without a run = %+v", bareRow)
	}
}

func TestListInboxPrimaryActionFollowsTheBlocker(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ctx := context.Background()
	for n, code := range []store.BlockerCode{
		store.BlockerWorkspaceDirty, store.BlockerGitHubUnreachable, store.BlockerBindingMissing,
		store.BlockerCIRed, store.BlockerMergeStarved, store.BlockerRetriesExhausted, store.BlockerAgentNoCommit,
	} {
		id := seedInboxItem(t, st, n+1)
		if _, err := st.StageRepo().StartBlockedRun(ctx, store.StageRunBlock{WorkItemID: id, Stage: store.StageReview, Code: code, Detail: "d"}); err != nil {
			t.Fatalf("blocked run: %v", err)
		}
	}
	rows, _, err := srv.ListInbox(ctx, "", 50, "")
	if err != nil {
		t.Fatalf("list inbox: %v", err)
	}
	got := map[string]string{}
	for _, row := range rows {
		got[row.BlockerCode] = row.PrimaryAction
	}
	want := map[string]string{
		string(store.BlockerWorkspaceDirty):    ActionCleanWorkspace,
		string(store.BlockerGitHubUnreachable): ActionRecheck,
		string(store.BlockerBindingMissing):    ActionRebind,
		string(store.BlockerCIRed):             ActionFixCI,
		string(store.BlockerMergeStarved):      ActionMergeNow,
		string(store.BlockerRetriesExhausted):  ActionRetry,
		string(store.BlockerAgentNoCommit):     ActionRetry,
	}
	for code, action := range want {
		if got[code] != action {
			t.Errorf("primary action for %s = %q, want %q", code, got[code], action)
		}
	}
}

func TestInboxStallFollowsConfiguredFreshness(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	srv.SetStallFreshness(2 * time.Minute)
	ctx := context.Background()
	quiet := seedInboxItem(t, st, 1)
	stale := seedInboxItem(t, st, 2)
	now := time.Now()
	for id, lastBeat := range map[string]time.Time{quiet: now.Add(-90 * time.Second), stale: now.Add(-3 * time.Minute)} {
		runID, err := st.StageRepo().StartRun(ctx, store.StageRunStart{WorkItemID: id, Stage: store.StageReview, TriggeredBy: "delivery:review/d"})
		if err != nil {
			t.Fatalf("start run %s: %v", id, err)
		}
		if err := st.StageRepo().Heartbeat(ctx, runID, lastBeat); err != nil {
			t.Fatalf("heartbeat %s: %v", id, err)
		}
	}
	rows, _, err := srv.ListInbox(ctx, "", 50, "")
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	if rows[0].WorkItemID != stale || rows[0].Derived != "stalled" || rows[0].PrimaryAction != ActionRetry {
		t.Fatalf("stale run = %+v, want it first, marked stalled, with retry offered", rows[0])
	}
	if rows[1].WorkItemID != quiet || rows[1].Derived != "" || rows[1].PrimaryAction != "" {
		t.Fatalf("quiet run = %+v; within the freshness window nothing is stalled or retryable", rows[1])
	}
	detail, err := srv.GetWorkItemDetail(ctx, quiet)
	if err != nil {
		t.Fatalf("detail: %v", err)
	}
	for _, action := range detail.Actions {
		if action == ActionRetry {
			t.Fatal("retry offered for a run inside the freshness window")
		}
	}
}

func TestWorkItemDetailReadNeverWrites(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ctx := context.Background()
	rec := srv.tasks.Upsert("acme/widget", "feat/x", "root-1", "thread-pr", TaskClaimed)
	srv.tasks.LinkPRThread(actionTestPR, rec)
	detail, err := srv.GetWorkItemDetail(ctx, actionTestPR)
	if err != nil || detail == nil || detail.Item.ID != actionTestPR {
		t.Fatalf("detail = %+v %v", detail, err)
	}
	if _, err := st.StageRepo().GetWorkItem(ctx, actionTestPR); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a read created the work item: %v", err)
	}
	rows, _, err := srv.ListInbox(ctx, "", 50, "")
	if err != nil || len(rows) != 0 {
		t.Fatalf("a read put the item in the inbox: rows=%d err=%v", len(rows), err)
	}
	// A refused action stores nothing either.
	if out, err := srv.FireAction(ctx, "owner", FireActionRequest{WorkItemID: actionTestPR, Action: ActionRetry}); err != nil || out.Accepted {
		t.Fatalf("retry on an idle item = %+v %v", out, err)
	}
	if _, err := st.StageRepo().GetWorkItem(ctx, actionTestPR); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a refused action recorded the work item: %v", err)
	}
	if out, err := srv.FireAction(ctx, "owner", FireActionRequest{WorkItemID: actionTestPR, Action: ActionReReview}); err != nil || !out.Accepted {
		t.Fatalf("re-review = %+v %v", out, err)
	}
	if _, err := st.StageRepo().GetWorkItem(ctx, actionTestPR); err != nil {
		t.Fatalf("the mutation did not record the work item: %v", err)
	}
}

func TestReReviewConcurrentActionsQueueOne(t *testing.T) {
	h := newReviewButtonHarness(t)
	d := h.park("")
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := h.srv.FireAction(context.Background(), "owner", FireActionRequest{WorkItemID: reviewButtonPR, Action: ActionReReview})
			if err == nil && out.Accepted {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := len(queuedReviews(d)); n != 1 {
		t.Fatalf("queued reviews after 20 concurrent actions = %d, want 1", n)
	}
	if accepted.Load() != 1 {
		t.Fatalf("accepted actions = %d, want 1", accepted.Load())
	}
}

func TestNotAutoRetryableReasonIsCodedAndWorded(t *testing.T) {
	reason := notAutoRetryableReason("review", failureBuild.label())
	if reason != "review stopped on build/test failure — not auto-retryable, operator action required" {
		t.Fatalf("reason = %q", reason)
	}
	if code, ok := blockerCodeFor(reason); !ok || code != store.BlockerGateFailed {
		t.Fatalf("blocker code = %q %v, want gate_failed", code, ok)
	}
	if copy := describeBlock(reason); copy.Headline != "The review run stopped: build or tests failed — occa does not retry this on its own." || !strings.Contains(copy.Next, "Retry") {
		t.Fatalf("block copy = %+v", copy)
	}
	for _, class := range []failureClass{failureTimeout, failureTransport, failureModel} {
		if code, ok := blockerCodeFor(notAutoRetryableReason("fix", class.label())); !ok || code != store.BlockerGateFailed {
			t.Fatalf("%v: blocker code = %q %v", class, code, ok)
		}
	}
}

func TestUnknownFailureBlocksAtOnceAsGateFailed(t *testing.T) {
	var calls int64
	exec := func(ctx context.Context, platform, channelID, prompt string, workCtx *WebhookWorkContext) error {
		atomic.AddInt64(&calls, 1)
		if workCtx.ThreadID == "" {
			workCtx.ThreadID = "thread-pr"
		}
		return errors.New("harness exploded")
	}
	srv, st, url := newRetryHarness(t, exec)
	srv.SetStageRepo(st.StageRepo())
	body := prReviewBody(7, "feat/x", "owner", "commented", "c0ffee-gate-1")
	if resp := post(t, url+"/review?secret=s3cret", "del-gate-1", "pull_request_review", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("post: status %d", resp.StatusCode)
	}
	waitForDeliveryStatus(t, st, "github-widget-review", "del-gate-1", store.WebhookStatusFailed)
	if got := atomic.LoadInt64(&calls); got != 1 {
		t.Fatalf("executor calls = %d, want 1: an unknown failure is not retried", got)
	}
	run, err := st.PRQueueRepo().Get(context.Background(), "acme/widget#7")
	want := "review stopped on build/test failure — not auto-retryable, operator action required"
	if err != nil || run == nil || run.Status != store.PRStatusBlocked || run.BlockedReason != want {
		t.Fatalf("pr row = %+v %v; want blocked with %q", run, err, want)
	}
	assertStageRuns(t, st, "acme/widget#7", []stageRunWant{{store.StageReview, 1, store.StageStateBlocked, store.BlockerGateFailed}})
}

func TestWorkspaceBlockKeepsTheWorktreePath(t *testing.T) {
	c := newHandoffServer(t, nil, PRStateOpen)
	c.srv.SetStageRepo(c.st.StageRepo())
	ctx := context.Background()
	if _, err := c.st.PRQueueRepo().EnsurePR(ctx, "acme/widget#7", "thread-7", "root-7"); err != nil {
		t.Fatalf("ensure pr: %v", err)
	}
	row, _ := c.st.PRQueueRepo().Get(ctx, "acme/widget#7")
	row.ActiveKind = "fix"
	path := "/projects/widget/.occa-workspaces/fix-abc123"
	werr := &WorkspacePathError{Path: path, Err: fmt.Errorf("%w: isolated workspace %s has uncommitted changes", ErrWorkspaceDirty, path)}
	if !errors.Is(werr, ErrWorkspaceDirty) || WorkspacePathOf(werr) != path || WorkspacePathOf(ErrWorkspaceDirty) != "" {
		t.Fatalf("WorkspacePathError must keep its sentinel and name its path: %v", werr)
	}
	c.srv.handOffWorkspace(fixEndpointWithWorkspace(), "acme/widget#7", row, werr)
	waitForBlocked(t, c.st, "acme/widget#7")
	runs := stageRunsOf(t, c.st, "acme/widget#7")
	if len(runs) != 1 {
		t.Fatalf("stage runs = %+v, want one blocked attempt", runs)
	}
	if runs[0].State != store.StageStateBlocked || runs[0].BlockerCode != store.BlockerWorkspaceDirty || runs[0].WorkspacePath != path {
		t.Fatalf("blocked run = %+v, want workspace_dirty with the worktree path", runs[0])
	}
}

// dirtyWorktree is a git checkout that occa owns: a committed file, a dirty
// tracked file and an untracked one.
func dirtyWorktree(t *testing.T, owned bool) string {
	t.Helper()
	root := t.TempDir()
	ws := filepath.Join(root, ".occa-workspaces", "fix-abc123")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", ws}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("init", "-q")
	if err := os.WriteFile(filepath.Join(ws, "tracked.txt"), []byte("committed\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	git("add", "-A")
	git("commit", "-q", "-m", "base")
	dirty := func() {
		if err := os.WriteFile(filepath.Join(ws, "tracked.txt"), []byte("edited by a crashed run\n"), 0o644); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := os.WriteFile(filepath.Join(ws, "untracked.txt"), []byte("left over\n"), 0o644); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	dirty()
	if owned {
		now := time.Now().Unix()
		if err := writeIsolatedMetadata(ws, isolatedMetadata{Owner: "occa", DeliveryID: "del-1", Revision: "abc123", CreatedAt: now, ExpiresAt: now + 3600}); err != nil {
			t.Fatalf("write workspace metadata: %v", err)
		}
	}
	return ws
}

func worktreeStatus(t *testing.T, dir string) string {
	t.Helper()
	out, err := exec.Command("git", "-C", dir, "status", "--porcelain").CombinedOutput()
	if err != nil {
		t.Fatalf("git status: %v: %s", err, out)
	}
	return string(out)
}

func seedBlockedWorkspace(t *testing.T, st *store.SQLiteStore, path string) {
	t.Helper()
	ctx := context.Background()
	seedActionWorkItem(t, st)
	if _, err := st.StageRepo().StartBlockedRun(ctx, store.StageRunBlock{
		WorkItemID: actionTestPR, Stage: store.StageFix, Code: store.BlockerWorkspaceDirty,
		Detail: "fix could not get its worktree — operator action required", WorkspacePath: path,
	}); err != nil {
		t.Fatalf("blocked run: %v", err)
	}
	if _, err := st.PRQueueRepo().EnsurePR(ctx, actionTestPR, "thread-pr", "root-1"); err != nil {
		t.Fatalf("ensure pr: %v", err)
	}
	if err := st.PRQueueRepo().SetBlocked(ctx, actionTestPR, "fix could not get its worktree — operator action required"); err != nil {
		t.Fatalf("block pr: %v", err)
	}
}

func TestCleanWorkspaceSnapshotThenDiscard(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ws := dirtyWorktree(t, true)
	seedBlockedWorkspace(t, st, ws)
	ctx := context.Background()

	out, err := srv.FireAction(ctx, "owner", FireActionRequest{WorkItemID: actionTestPR, Action: ActionCleanWorkspace, Reason: "dirty after a crash", Params: map[string]string{"mode": "snapshot"}})
	if err != nil || !out.Accepted || !strings.Contains(out.Sentence, "workspace snapshot done") {
		t.Fatalf("snapshot = %+v %v", out, err)
	}
	if status := worktreeStatus(t, ws); status != "" {
		t.Fatalf("worktree still dirty after snapshot:\n%s", status)
	}
	stashes, err := exec.Command("git", "-C", ws, "stash", "list").CombinedOutput()
	if err != nil || len(strings.Fields(string(stashes))) == 0 {
		t.Fatalf("snapshot kept no stash: %q %v", stashes, err)
	}
	if row, _ := st.PRQueueRepo().Get(ctx, actionTestPR); row == nil || row.Status == store.PRStatusBlocked {
		t.Fatalf("queue still blocked after snapshot: %+v", row)
	}

	if err := st.PRQueueRepo().SetBlocked(ctx, actionTestPR, "fix could not get its worktree — operator action required"); err != nil {
		t.Fatalf("block pr again: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws, "untracked.txt"), []byte("left over again\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	out, err = srv.FireAction(ctx, "owner", FireActionRequest{WorkItemID: actionTestPR, Action: ActionCleanWorkspace, Reason: "discard is intended", Params: map[string]string{"mode": "discard"}})
	if err != nil || !out.Accepted || !strings.Contains(out.Sentence, "workspace discard done") {
		t.Fatalf("discard = %+v %v", out, err)
	}
	if status := worktreeStatus(t, ws); status != "" {
		t.Fatalf("worktree still dirty after discard:\n%s", status)
	}
	if _, err := os.Stat(filepath.Join(ws, "untracked.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("discard left the untracked file: %v", err)
	}
}

func TestCleanWorkspaceRefusesWhatOccaDoesNotOwn(t *testing.T) {
	srv, st, _ := operatorTestServer(t, func(_, _ string) bool { return true })
	ws := dirtyWorktree(t, false)
	seedBlockedWorkspace(t, st, ws)
	for _, mode := range []string{"snapshot", "discard"} {
		out, err := srv.FireAction(context.Background(), "owner", FireActionRequest{
			WorkItemID: actionTestPR, Action: ActionCleanWorkspace, Reason: "please", Params: map[string]string{"mode": mode},
		})
		if err != nil || out.Accepted || out.Code != refusalActionNotLegal || !strings.Contains(out.Sentence, "occa-owned") {
			t.Fatalf("%s on an unowned checkout = %+v %v", mode, out, err)
		}
	}
	if worktreeStatus(t, ws) == "" {
		t.Fatal("an unowned checkout was cleaned")
	}
	out, err := srv.FireAction(context.Background(), "owner", FireActionRequest{
		WorkItemID: actionTestPR, Action: ActionCleanWorkspace, Reason: "please", Params: map[string]string{"mode": "rebase"},
	})
	if err != nil || out.Accepted || !strings.Contains(out.Sentence, "snapshot or discard") {
		t.Fatalf("unknown mode = %+v %v", out, err)
	}
}

type recordingGH struct {
	mu   sync.Mutex
	cmds []string
}

func (r *recordingGH) Run(_ context.Context, _ string, args ...string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cmds = append(r.cmds, strings.Join(args, " "))
	return "", nil
}

func (r *recordingGH) commands() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.cmds...)
}

func TestMergeOverrideBypassesTheGateAndMirrorsTheReason(t *testing.T) {
	h := newCodeMergeHarness(t, config.MergePolicy{Method: "squash", DeleteBranch: true})
	gh := &recordingGH{}
	h.srv.SetGHRunner(gh)
	h.srv.SetReconcileFacts(func(ctx context.Context, repo, number string) (ReconcileFacts, error) {
		return ReconcileFacts{State: "OPEN", HeadSHA: codeMergeHead, ApprovalCandidate: false}, nil
	})
	h.mu.Lock()
	h.facts.HeadVerdict = ""
	h.mu.Unlock()
	ep := prTestEndpoint("merge", "/merge", config.AutomationFull)
	ep.Merge = config.MergePolicy{Method: "squash", DeleteBranch: true}
	ctx := context.Background()

	reason, err := h.srv.runCodeMerge(ctx, ep, &WebhookWorkContext{PRKey: "acme/widget#7", DeliveryID: "action-merge-1"})
	if err != nil || reason != refusalNoHeadApproval || len(h.merges) != 0 {
		t.Fatalf("without an override: reason=%q err=%v merges=%v", reason, err, h.merges)
	}

	h.srv.mergeOverrides.Store("action-merge-2", "CI is green out of band")
	workCtx := &WebhookWorkContext{PRKey: "acme/widget#7", DeliveryID: "action-merge-2"}
	reason, err = h.srv.runCodeMerge(ctx, ep, workCtx)
	if err != nil || reason != "" || len(h.merges) != 1 {
		t.Fatalf("with an override: reason=%q err=%v merges=%v", reason, err, h.merges)
	}
	if !strings.Contains(workCtx.AgentReply, "operator override: CI is green out of band") {
		t.Fatalf("agent reply = %q", workCtx.AgentReply)
	}
	var mirrored bool
	for _, cmd := range gh.commands() {
		if strings.HasPrefix(cmd, "pr comment 7 --repo acme/widget --body ") && strings.Contains(cmd, "operator override") && strings.Contains(cmd, "CI is green out of band") {
			mirrored = true
		}
	}
	if !mirrored {
		t.Fatalf("the override reason was not mirrored on the PR: %v", gh.commands())
	}
	// The override is one-shot: the same delivery id merges as an ordinary one.
	if _, has := h.srv.mergeOverrides.Load("action-merge-2"); has {
		t.Fatal("the override outlived its delivery")
	}
}
