package store

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

func inboxItem(t *testing.T, repo StageRepo, number int) string {
	t.Helper()
	id := "acme/widget#" + strconv.Itoa(number)
	if err := repo.UpsertWorkItem(context.Background(), WorkItem{ID: id, Repo: "acme/widget", Number: number, Kind: WorkItemPullRequest}); err != nil {
		t.Fatalf("upsert %s: %v", id, err)
	}
	return id
}

func inboxIDs(entries []InboxEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Item.ID)
	}
	return out
}

// The inbox is ranked over every open item, whatever its age, so the item that
// waits on an operator is never pushed off the first page by younger ones.
func TestListInboxRanksAcrossEveryOpenItem(t *testing.T) {
	s := tempStore(t)
	repo := s.StageRepo()
	ctx := context.Background()
	now := time.Now()

	blocked := inboxItem(t, repo, 1)
	if _, err := repo.StartBlockedRun(ctx, StageRunBlock{WorkItemID: blocked, Stage: StageFix, Code: BlockerWorkspaceDirty, Detail: "dirty", WorkspacePath: "/ws/fix-1"}); err != nil {
		t.Fatalf("blocked run: %v", err)
	}
	running := inboxItem(t, repo, 2)
	runID, err := repo.StartRun(ctx, StageRunStart{WorkItemID: running, Stage: StageReview, TriggeredBy: "delivery:review/d"})
	if err != nil {
		t.Fatalf("start run: %v", err)
	}
	if err := repo.Heartbeat(ctx, runID, now.Add(-30*time.Second)); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	failed := inboxItem(t, repo, 3)
	if _, err := repo.StartRun(ctx, StageRunStart{WorkItemID: failed, Stage: StageReview, TriggeredBy: "delivery:review/d"}); err != nil {
		t.Fatalf("start run: %v", err)
	}
	runs, err := repo.ListRuns(ctx, failed)
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs = %+v %v", runs, err)
	}
	if err := repo.EndRun(ctx, runs[0].ID, StageStateFailed, "failed"); err != nil {
		t.Fatalf("end run: %v", err)
	}
	waiting := inboxItem(t, repo, 4)
	if _, err := repo.StartRun(ctx, StageRunStart{WorkItemID: waiting, Stage: StageMerge, TriggeredBy: "delivery:merge/d"}); err != nil {
		t.Fatalf("start run: %v", err)
	}
	if _, err := s.db.Exec(`UPDATE stage_run SET state = 'waiting_human' WHERE work_item_id = ?`, waiting); err != nil {
		t.Fatalf("waiting_human: %v", err)
	}
	bare := inboxItem(t, repo, 6)
	closed := inboxItem(t, repo, 7)
	if err := repo.SetWorkItemState(ctx, closed, WorkItemDone); err != nil {
		t.Fatalf("close: %v", err)
	}
	// The reader's clock is taken once every row exists: a row stamped in a
	// later second than an earlier clock would read as younger than zero.
	now = time.Now()

	entries, err := repo.ListInbox(ctx, "", now, 2*time.Minute, 3, 0)
	if err != nil {
		t.Fatalf("ListInbox: %v", err)
	}
	// blocked, then waiting for a person, then failed.
	if got := inboxIDs(entries); strings.Join(got, ",") != blocked+","+waiting+","+failed {
		t.Fatalf("first page = %v, want %s, %s, %s", got, blocked, waiting, failed)
	}
	if entries[0].Run == nil || entries[0].Run.WorkspacePath != "/ws/fix-1" || entries[0].Run.BlockerCode != BlockerWorkspaceDirty {
		t.Fatalf("blocked entry = %+v", entries[0].Run)
	}
	// A row that never started counts its age from the row, not from 1970.
	if age := entries[0].AgeSeconds; age < 0 || age > 60 {
		t.Fatalf("age of a run that never started = %d", age)
	}
	entries, err = repo.ListInbox(ctx, "", now, 2*time.Minute, 3, 3)
	if err != nil {
		t.Fatalf("ListInbox page 2: %v", err)
	}
	if got := inboxIDs(entries); strings.Join(got, ",") != running+","+bare {
		t.Fatalf("second page = %v, want %s, %s", got, running, bare)
	}
	if entries[1].Run != nil || entries[1].AgeSeconds > 60 {
		t.Fatalf("bare entry = %+v", entries[1])
	}

	// A stale heartbeat ranks between waiting-for-a-person and failed, and only
	// while a freshness is configured.
	if err := repo.Heartbeat(ctx, runID, now.Add(-3*time.Minute)); err != nil {
		t.Fatalf("stale heartbeat: %v", err)
	}
	entries, err = repo.ListInbox(ctx, "", now, 2*time.Minute, 10, 0)
	if err != nil {
		t.Fatalf("ListInbox stalled: %v", err)
	}
	if got := inboxIDs(entries); strings.Join(got, ",") != blocked+","+waiting+","+running+","+failed+","+bare {
		t.Fatalf("stalled order = %v", got)
	}
	entries, err = repo.ListInbox(ctx, "", now, 0, 10, 0)
	if err != nil {
		t.Fatalf("ListInbox no freshness: %v", err)
	}
	if got := inboxIDs(entries); strings.Join(got, ",") != blocked+","+waiting+","+failed+","+running+","+bare {
		t.Fatalf("without a freshness nothing is stalled: %v", got)
	}

	entries, err = repo.ListInbox(ctx, "other/repo", now, 2*time.Minute, 10, 0)
	if err != nil || len(entries) != 0 {
		t.Fatalf("repo filter: %d entries %v", len(entries), err)
	}
	if entries, err = repo.ListInbox(ctx, "", now, 2*time.Minute, 0, 0); err != nil || len(entries) != 0 {
		t.Fatalf("no limit: %d entries %v", len(entries), err)
	}
}

func TestBlockedRunKeepsTheWorktreePath(t *testing.T) {
	s := tempStore(t)
	repo := s.StageRepo()
	ctx := context.Background()
	seedStageItem(t, repo)

	id, err := repo.StartBlockedRun(ctx, StageRunBlock{WorkItemID: stageTestItem, Stage: StageFix, Code: BlockerWorkspaceDirty, Detail: "dirty", WorkspacePath: "/ws/fix"})
	if err != nil {
		t.Fatalf("StartBlockedRun: %v", err)
	}
	run, err := repo.LatestBlockedRun(ctx, stageTestItem)
	if err != nil || run.ID != id || run.WorkspacePath != "/ws/fix" {
		t.Fatalf("blocked run = %+v %v", run, err)
	}

	pendingID, err := repo.QueueRun(ctx, StageRunStart{WorkItemID: stageTestItem, Stage: StageReview, TriggeredBy: "delivery:review/d"})
	if err != nil {
		t.Fatalf("QueueRun: %v", err)
	}
	if _, err := repo.BlockPending(ctx, StageRunBlock{WorkItemID: stageTestItem, Stage: StageReview, Code: BlockerWorkspaceDirty, Detail: "dirty", WorkspacePath: "/ws/review"}, pendingID); err != nil {
		t.Fatalf("BlockPending: %v", err)
	}
	runs, err := repo.ListRuns(ctx, stageTestItem)
	if err != nil || len(runs) != 2 {
		t.Fatalf("runs = %+v %v", runs, err)
	}
	for _, run := range runs {
		if run.Stage == StageReview && (run.State != StageStateBlocked || run.WorkspacePath != "/ws/review") {
			t.Fatalf("blocked pending run = %+v", run)
		}
	}
	// A block without a path leaves whatever the run already recorded.
	if _, err := s.db.Exec(`UPDATE stage_run SET state = 'pending', workspace_path = '/ws/kept' WHERE id = ?`, runs[1].ID); err != nil {
		t.Fatalf("reset run: %v", err)
	}
	if _, err := repo.BlockPending(ctx, StageRunBlock{WorkItemID: stageTestItem, Stage: runs[1].Stage, Code: BlockerRetriesExhausted, Detail: "exhausted"}, runs[1].ID); err != nil {
		t.Fatalf("BlockPending without a path: %v", err)
	}
	kept, err := repo.ListRuns(ctx, stageTestItem)
	if err != nil || len(kept) != 2 || kept[1].WorkspacePath != "/ws/kept" || kept[1].State != StageStateBlocked {
		t.Fatalf("runs after a path-less block = %+v %v", kept, err)
	}
}

func TestRecentActivityQueriesOrderAndLimit(t *testing.T) {
	s := tempStore(t)
	repo := s.StageRepo()
	ctx := context.Background()
	first := inboxItem(t, repo, 21)
	second := inboxItem(t, repo, 22)
	if _, err := repo.StartRun(ctx, StageRunStart{WorkItemID: first, Stage: StageReview, TriggeredBy: "delivery:review/d1"}); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if _, err := repo.StartRun(ctx, StageRunStart{WorkItemID: second, Stage: StageFix, TriggeredBy: "delivery:fix/d2"}); err != nil {
		t.Fatalf("second run: %v", err)
	}
	for _, id := range []string{first, second} {
		if _, _, err := repo.RecordAction(ctx, ActionRequest{WorkItemID: id, Action: "retry", Actor: "owner", IdempotencyKey: "key-" + id, Result: "accepted"}); err != nil {
			t.Fatalf("record action %s: %v", id, err)
		}
	}
	runs, err := repo.ListRecentRuns(ctx, 10)
	if err != nil || len(runs) != 2 || runs[0].WorkItemID != second || runs[1].WorkItemID != first {
		t.Fatalf("recent runs = %+v %v", runs, err)
	}
	actions, err := repo.ListRecentActions(ctx, 10)
	if err != nil || len(actions) != 2 || actions[0].WorkItemID != second || actions[1].WorkItemID != first {
		t.Fatalf("recent actions = %+v %v", actions, err)
	}
	if actions, err = repo.ListRecentActions(ctx, 1); err != nil || len(actions) != 1 || actions[0].WorkItemID != second {
		t.Fatalf("limited actions = %+v %v", actions, err)
	}
}
