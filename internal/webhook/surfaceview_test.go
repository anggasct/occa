package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/channel"
	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/relay"
	"github.com/anggasct/occa/internal/store"
)

const surfaceTestReason = "review exhausted after 2/2 retries (model error) — operator action required"

// ensureRecord gives a PR the rows every surface read needs: a queue row
// working on one lane, a work item, and the stage store behind both.
func ensureRecord(t *testing.T, srv *Server, st *store.SQLiteStore, prKey string, stage store.Stage) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.PRQueueRepo().EnsurePR(ctx, prKey, "thread-9", "parent-1"); err != nil {
		t.Fatalf("ensure pr: %v", err)
	}
	if err := st.PRQueueRepo().SetActive(ctx, prKey, string(stage), "ses-1", 1); err != nil {
		t.Fatalf("set active: %v", err)
	}
	repo, number, ok := splitPRKey(prKey)
	if !ok {
		t.Fatalf("pr key %q", prKey)
	}
	n, err := strconv.Atoi(number)
	if err != nil {
		t.Fatalf("pr number %q: %v", number, err)
	}
	srv.SetStageRepo(st.StageRepo())
	if err := st.StageRepo().UpsertWorkItem(ctx, store.WorkItem{ID: prKey, Repo: normalizeRepoKey(repo), Number: n, Kind: store.WorkItemPullRequest}); err != nil {
		t.Fatalf("upsert work item: %v", err)
	}
}

// seedFailedRecord puts a PR in the record the way a run ends when it fails
// without a block: the lane's newest run failed and the queue row stays
// active.
func seedFailedRecord(t *testing.T, srv *Server, st *store.SQLiteStore, prKey string, stage store.Stage) {
	t.Helper()
	ensureRecord(t, srv, st, prKey, stage)
	ctx := context.Background()
	id, err := st.StageRepo().StartRun(ctx, store.StageRunStart{WorkItemID: prKey, Stage: stage, TriggeredBy: "delivery:test/del-1"})
	if err != nil {
		t.Fatalf("start run: %v", err)
	}
	if err := st.StageRepo().EndRun(ctx, id, store.StageStateFailed, "failed in test"); err != nil {
		t.Fatalf("end run: %v", err)
	}
}

// seedBlockedRecord puts a PR in the record the way a block does: the queue
// row blocked, with a blocked attempt of the lane beside it.
func seedBlockedRecord(t *testing.T, srv *Server, st *store.SQLiteStore, prKey string, stage store.Stage, reason string) {
	t.Helper()
	ensureRecord(t, srv, st, prKey, stage)
	ctx := context.Background()
	if _, err := st.StageRepo().StartBlockedRun(ctx, store.StageRunBlock{WorkItemID: prKey, Stage: stage, Code: store.BlockerRetriesExhausted, Detail: reason}); err != nil {
		t.Fatalf("blocked run: %v", err)
	}
	if err := st.PRQueueRepo().SetBlocked(ctx, prKey, reason); err != nil {
		t.Fatalf("block pr: %v", err)
	}
}

// No lane writes blocked or failed. The two phases are named only where they
// are defined, projected, or used by the blocked notice.
func TestHeldPhasesAreProjectedNotWritten(t *testing.T) {
	allowed := map[string]bool{"phase.go": true, "surfaceview.go": true, "blockcopy.go": true}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || allowed[name] {
			continue
		}
		checked++
		body, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, held := range []string{"PhaseBlocked", "PhaseFailed"} {
			if strings.Contains(string(body), held) {
				t.Errorf("%s names %s: a hold is read from the record, never written by a lane", name, held)
			}
		}
	}
	if checked < 10 {
		t.Fatalf("scanned %d files; the source test must cover the package", checked)
	}
}

func TestSurfaceLinesKeepTheLaneBesideTheHold(t *testing.T) {
	cases := []struct {
		name         string
		view         surfaceView
		parent, head string
	}{
		{"lane", surfaceView{lane: PhaseFix}, "🔨 acme/widget#7 — fix", "🔨 fix"},
		{"blocked", surfaceView{lane: PhaseFix, held: PhaseBlocked}, "🔴 acme/widget#7 — fix · blocked", "🔴 fix · blocked"},
		{"failed", surfaceView{lane: PhaseReview, held: PhaseFailed}, "❌ acme/widget#7 — review · failed", "❌ review · failed"},
		{"blocked without a lane", surfaceView{held: PhaseBlocked}, "🔴 acme/widget#7 — blocked", "🔴 blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := FormatSurfaceParent("acme/widget", "7", tc.view, nil); got != tc.parent {
				t.Errorf("parent = %q, want %q", got, tc.parent)
			}
			if got := FormatThreadStatusLineFor(tc.view, "merge (1)", "", "", "do it", nil); got != "📌 Status — "+tc.head+" · queued: merge (1) · ACTION: do it" {
				t.Errorf("status line = %q", got)
			}
		})
	}
	// The phase-only formatters keep their output: a held phase alone reads
	// as the hold, the way a task thread without a record always has.
	for _, phase := range KnownPhases {
		want := PhaseIcon(phase, nil) + " acme/widget#7 — " + string(phase)
		if got := FormatPhaseParent("acme/widget", "7", phase, nil); got != want {
			t.Errorf("FormatPhaseParent(%s) = %q, want %q", phase, got, want)
		}
		if got := FormatThreadStatusLine(phase, "", "", "", "", nil); got != "📌 Status — "+PhaseIcon(phase, nil)+" "+string(phase) {
			t.Errorf("FormatThreadStatusLine(%s) = %q", phase, got)
		}
	}
}

func TestSurfaceLaneHeldReadsTheRecord(t *testing.T) {
	ctx := context.Background()
	prKey := "acme/widget#181"

	t.Run("nothing recorded", func(t *testing.T) {
		srv, _, _ := newSurfaceServer(t)
		if view := srv.surfaceLaneHeld(ctx, prKey, ""); view != (surfaceView{}) {
			t.Fatalf("view = %+v, want empty", view)
		}
	})
	t.Run("registry lane, record empty", func(t *testing.T) {
		srv, _, _ := newSurfaceServer(t)
		srv.syncPhaseParent(ctx, srv.endpoints["/review"], prKey, surfaceEnvelope(), PhaseReview)
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseReview || view.held != "" {
			t.Fatalf("view = %+v, want the review lane unheld", view)
		}
	})
	t.Run("blocked row names its lane from the queue row", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		if _, err := st.PRQueueRepo().EnsurePR(ctx, prKey, "thread-9", "parent-1"); err != nil {
			t.Fatal(err)
		}
		if err := st.PRQueueRepo().SetActive(ctx, prKey, "fix", "ses-1", 1); err != nil {
			t.Fatal(err)
		}
		if err := st.PRQueueRepo().SetBlocked(ctx, prKey, surfaceTestReason); err != nil {
			t.Fatal(err)
		}
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseFix || view.held != PhaseBlocked {
			t.Fatalf("view = %+v, want fix · blocked", view)
		}
	})
	t.Run("blocked row and blocked run", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		seedBlockedRecord(t, srv, st, prKey, store.StageMerge, surfaceTestReason)
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseMerge || view.held != PhaseBlocked {
			t.Fatalf("view = %+v, want merge · blocked", view)
		}
	})
	t.Run("blocked row without a lane", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		if _, err := st.PRQueueRepo().EnsurePR(ctx, prKey, "thread-9", "parent-1"); err != nil {
			t.Fatal(err)
		}
		if err := st.PRQueueRepo().SetBlocked(ctx, prKey, "merge starved — manual action"); err != nil {
			t.Fatal(err)
		}
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != "" || view.held != PhaseBlocked || view.text() != "blocked" {
			t.Fatalf("view = %+v, want the hold alone", view)
		}
	})
	t.Run("failed run, nothing retries it", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		seedFailedRecord(t, srv, st, prKey, store.StageFix)
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseFix || view.held != PhaseFailed {
			t.Fatalf("view = %+v, want fix · failed", view)
		}
	})
	t.Run("failed run with a retry waiting", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		seedFailedRecord(t, srv, st, prKey, store.StageFix)
		if err := st.PRQueueRepo().SetRetryState(ctx, prKey, 1, time.Now().Add(time.Minute).Unix()); err != nil {
			t.Fatal(err)
		}
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseFix || view.held != "" {
			t.Fatalf("view = %+v, want the fix lane unheld while a retry waits", view)
		}
	})
	t.Run("a failed run on a blocked PR reads as blocked", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		seedFailedRecord(t, srv, st, prKey, store.StageFix)
		if err := st.PRQueueRepo().SetBlocked(ctx, prKey, surfaceTestReason); err != nil {
			t.Fatal(err)
		}
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseFix || view.held != PhaseBlocked {
			t.Fatalf("view = %+v, want fix · blocked", view)
		}
	})
	t.Run("a merged surface is never held", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		seedBlockedRecord(t, srv, st, prKey, store.StageMerge, surfaceTestReason)
		if err := st.PRQueueRepo().Unblock(ctx, prKey); err != nil {
			t.Fatal(err)
		}
		srv.syncPhaseParent(ctx, srv.endpoints["/merged"], prKey, mergeSurfaceEnvelope(), PhaseMerged)
		if err := st.PRQueueRepo().SetBlocked(ctx, prKey, surfaceTestReason); err != nil {
			t.Fatal(err)
		}
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseMerged || view.held != "" {
			t.Fatalf("view = %+v, want merged alone", view)
		}
	})
	t.Run("a failed run before recording reads from the delivery", func(t *testing.T) {
		srv, st, _ := newSurfaceServer(t)
		if _, err := st.PRQueueRepo().EnsurePR(ctx, prKey, "thread-9", "parent-1"); err != nil {
			t.Fatal(err)
		}
		if err := st.PRQueueRepo().SetActive(ctx, prKey, "fix", "ses-1", 1); err != nil {
			t.Fatal(err)
		}
		id := seedProcessingDelivery(t, st, "github-widget-fix", "del-failed", "pull_request_review")
		if err := st.WebhookDeliveryRepo().SetPRKey(ctx, id, prKey); err != nil {
			t.Fatal(err)
		}
		if ok, err := st.WebhookDeliveryRepo().Transition(ctx, id, []store.WebhookStatus{store.WebhookStatusProcessing}, store.WebhookStatusFailed, "boom"); err != nil || !ok {
			t.Fatalf("fail the delivery: %v (moved %v)", err, ok)
		}
		view := srv.surfaceLaneHeld(ctx, prKey, "")
		if view.lane != PhaseFix || view.held != PhaseFailed {
			t.Fatalf("view = %+v, want fix · failed", view)
		}
	})
}

// A lane outcome paints the cards from the record: the six outcomes that end
// blocked show the lane beside the hold on both cards, and the other four
// paint exactly what they painted before the hold was projected. The last
// write of a sequence is the button refresh once the thread is known; it
// keeps the line.
func TestLaneOutcomeCards(t *testing.T) {
	ok := func(*Server, int, *WebhookWorkContext) error { return nil }
	cases := []struct {
		name     string
		workflow string
		event    string
		act      func(srv *Server, n int, workCtx *WebhookWorkContext) error
		posted   func(n int) bool
		setup    func(srv *Server)
		receipt  store.WebhookStatus
		parent   []string
		pinned   string
	}{
		{
			name: "review completes", workflow: "review", event: "commented", act: ok,
			receipt: store.WebhookStatusCompleted,
			parent:  []string{"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m", "👀 acme/widget#7 — review · 1 run · ⏱️ 0m", "👀 acme/widget#7 — review · 1 run"},
			pinned:  "📌 Status — 👀 review · next: review",
		},
		{
			name: "review not posted then retried", workflow: "review", event: "commented", act: ok,
			posted:  func(n int) bool { return n >= 2 },
			receipt: store.WebhookStatusCompleted,
			parent:  []string{"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m", "👀 acme/widget#7 — review · 1 run · ⏱️ 0m", "👀 acme/widget#7 — review · 1 run · 1 retry"},
			pinned:  "📌 Status — 👀 review · next: review",
		},
		{
			name: "review never posted", workflow: "review", event: "commented", act: ok,
			posted:  func(int) bool { return false },
			receipt: store.WebhookStatusFailed,
			parent: []string{
				"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m",
				"👀 acme/widget#7 — review · 1 run · ⏱️ 0m",
				"🔴 acme/widget#7 — review · blocked · 1 run · 2 retries · 0m total",
				"🔴 acme/widget#7 — review · blocked · 1 run · 2 retries · 0m total",
			},
			pinned: "📌 Status — 🔴 review · blocked · ACTION: The review run failed 2 times in a row: the review was not posted on GitHub. — use the buttons below",
		},
		{
			name: "fix changes nothing", workflow: "fix", event: "changes_requested",
			act:     func(*Server, int, *WebhookWorkContext) error { return errNoWorkInLease },
			receipt: store.WebhookStatusFailed,
			parent: []string{
				"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m",
				"🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 2 retries · 0m total",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 2 retries · 0m total",
			},
			pinned: "📌 Status — 🔴 fix · blocked · ACTION: The fix run finished without changing anything. — use the buttons below",
		},
		{
			name: "fix model errors exhaust retries", workflow: "fix", event: "changes_requested",
			act:     func(*Server, int, *WebhookWorkContext) error { return relay.ErrWebhookAgentResponse },
			receipt: store.WebhookStatusFailed,
			parent: []string{
				"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m",
				"🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 2 retries · 0m total",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 2 retries · 0m total",
			},
			pinned: "📌 Status — 🔴 fix · blocked · ACTION: The fix run failed 2 times in a row: the model returned an error. — use the buttons below",
		},
		{
			name: "fix denied a permission", workflow: "fix", event: "changes_requested",
			act:     func(*Server, int, *WebhookWorkContext) error { return relay.ErrWebhookPermissionDenied },
			receipt: store.WebhookStatusFailed,
			parent: []string{
				"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m",
				"🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 0m total",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 0m total",
			},
			pinned: "📌 Status — 🔴 fix · blocked · ACTION: The fix run was refused access it asked for. — use the buttons below",
		},
		{
			name: "fix hit a provider limit", workflow: "fix", event: "changes_requested",
			act: func(*Server, int, *WebhookWorkContext) error {
				return fmt.Errorf("%w: quota reached", relay.ErrWebhookProviderLimit)
			},
			receipt: store.WebhookStatusFailed,
			parent: []string{
				"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m",
				"🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 0m total",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 0m total",
			},
			pinned: "📌 Status — 🔴 fix · blocked · ACTION: The fix run was refused by the model provider (limit reached). — use the buttons below",
		},
		{
			name: "fix fails while the PR state is unreadable", workflow: "fix", event: "changes_requested",
			act:     func(*Server, int, *WebhookWorkContext) error { return relay.ErrWebhookAgentResponse },
			setup:   func(srv *Server) { setPRState(srv, "", errors.New("gh down")) },
			receipt: store.WebhookStatusFailed,
			parent: []string{
				"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m",
				"🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 0m total",
				"🔴 acme/widget#7 — fix · blocked · 1 run · 0m total",
			},
			pinned: "📌 Status — 🔴 fix · blocked · ACTION: occa could not read this PR's state from GitHub. — use the buttons below",
		},
		{
			name: "operator cancels a running fix", workflow: "fix", event: "changes_requested",
			act: func(srv *Server, _ int, _ *WebhookWorkContext) error {
				srv.dispatcherFor(stagePR).requestCancel()
				return relay.ErrWebhookAgentResponse
			},
			receipt: store.WebhookStatusSkipped,
			parent:  []string{"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m", "🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m"},
			pinned:  "",
		},
		{
			name: "operator skips a running fix", workflow: "fix", event: "changes_requested",
			act: func(srv *Server, _ int, _ *WebhookWorkContext) error {
				srv.dispatcherFor(stagePR).requestSkip()
				return relay.ErrWebhookAgentResponse
			},
			receipt: store.WebhookStatusSkipped,
			parent:  []string{"⏳ acme/widget#7 — queued · 1 run · ⏱️ 0m", "🔨 acme/widget#7 — fix · 1 run · ⏱️ 0m"},
			pinned:  "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep := prTestEndpoint(tc.workflow, "/"+tc.workflow, config.AutomationFull)
			srv, st, url := newStageServer(t, tc.act, ep)
			rec := &surfaceRecorder{}
			srv.SetSenderWithButtons(func(_ context.Context, _, _ string, text string, _ []channel.Button) (string, error) {
				rec.add(&rec.sent, surfaceMessage{text: text})
				return "parent-1", nil
			})
			srv.SetEditorWithButtons(func(_ context.Context, _, _, _ string, text string, _ []channel.Button) error {
				rec.add(&rec.edited, surfaceMessage{text: text})
				return nil
			})
			srv.SetSender(func(_ context.Context, _, _ string, text string) (string, error) {
				rec.add(&rec.threadSent, surfaceMessage{text: text})
				return "status-1", nil
			})
			srv.SetEditor(func(_ context.Context, _, _, _ string, text string) error {
				rec.add(&rec.threadSent, surfaceMessage{text: text})
				return nil
			})
			if tc.setup != nil {
				tc.setup(srv)
			}
			if tc.posted != nil {
				var mu sync.Mutex
				lookups := 0
				srv.reviewPosted = func(context.Context, string, string, time.Time) (bool, error) {
					mu.Lock()
					defer mu.Unlock()
					lookups++
					return tc.posted(lookups), nil
				}
			}
			body := prReviewBody(7, "feat/x", "owner", tc.event, "c0ffee1")
			if resp := post(t, url+"/"+tc.workflow+"?secret=s3cret", "del-stage", "pull_request_review", body); resp.StatusCode != http.StatusOK {
				t.Fatalf("post: status %d", resp.StatusCode)
			}
			waitForDeliveryStatus(t, st, ep.Name, "del-stage", tc.receipt)
			waitForSurfaceSettled(t, rec)
			sent, edited, _, _ := rec.snapshot()
			parent := make([]string, 0, len(sent)+len(edited))
			for _, m := range sent {
				parent = append(parent, m.text)
			}
			for _, m := range edited {
				if !strings.HasPrefix(m.text, threadStatusPrefix) {
					parent = append(parent, m.text)
				}
			}
			if strings.Join(parent, " | ") != strings.Join(tc.parent, " | ") {
				t.Fatalf("parent lines\n got %q\nwant %q", parent, tc.parent)
			}
			row, err := st.PRQueueRepo().Get(context.Background(), stagePR)
			if err != nil || row == nil {
				t.Fatalf("pr row: %v", err)
			}
			if row.ThreadStatusBase != tc.pinned {
				t.Fatalf("pinned line\n got %q\nwant %q", row.ThreadStatusBase, tc.pinned)
			}
		})
	}
}

// waitForSurfaceSettled returns once no card write landed for half a second.
func waitForSurfaceSettled(t *testing.T, rec *surfaceRecorder) {
	t.Helper()
	last := -1
	for i := 0; i < 60; i++ {
		time.Sleep(100 * time.Millisecond)
		sent, edited, _, thread := rec.snapshot()
		n := len(sent) + len(edited) + len(thread) + len(rec.threadSends())
		if n == last {
			return
		}
		last = n
	}
	t.Fatal("the cards never settled")
}

// An operator lifting a block repaints both cards at once: the parent shows
// the lane again and the pinned line asks for a Retry, because nothing is
// about to run.
func TestUnblockRepaintsTheCards(t *testing.T) {
	srv, st, rec := newSurfaceServer(t)
	ep := srv.endpoints["/review"]
	ctx := context.Background()
	prKey := "acme/widget#181"
	seedBlockedRecord(t, srv, st, prKey, store.StageReview, surfaceTestReason)
	srv.tasks.LinkPRThread(prKey, srv.tasks.Upsert("acme/widget", "feat/x", "root-1", "thread-9", TaskPROpened))
	srv.repaintPRParent(ctx, ep, prKey, surfaceEnvelope())

	out, err := srv.FireAction(ctx, "owner", FireActionRequest{WorkItemID: prKey, Action: ActionUnblock})
	if err != nil || !out.Accepted {
		t.Fatalf("unblock = %+v %v", out, err)
	}

	_, edited, _, _ := rec.snapshot()
	if len(edited) != 2 || edited[1].text != "👀 acme/widget#181 — review" {
		t.Fatalf("the parent must show the lane again: %+v", edited)
	}
	thread := rec.threadSends()
	if n := len(thread); n != 1 || thread[0].text != "📌 Status — 👀 review · ACTION: unblocked — press Retry to run it" {
		t.Fatalf("the pinned line must ask for a Retry: %+v", thread)
	}
	if _, phase, _, _ := srv.prSurfaceState(prKey); phase != PhaseReview {
		t.Fatalf("surface phase = %q, want the lane", phase)
	}
	if row, _ := st.PRQueueRepo().Get(ctx, prKey); row.Status != store.PRStatusActive {
		t.Fatalf("queue row = %s, want active", row.Status)
	}
}

// A restart empties the registry; a blocked PR still shows its lane beside
// the hold, read from the record.
func TestBlockedRowAfterRestartShowsItsLane(t *testing.T) {
	srv, st, rec := newSurfaceServer(t)
	prKey := "acme/widget#181"
	seedBlockedRecord(t, srv, st, prKey, store.StageFix, "fix could not get its worktree — operator action required")

	// Nothing was painted in this process: the registry is as empty as after
	// a restart.
	if _, _, _, known := srv.prSurfaceState(prKey); known {
		t.Fatal("the test needs an empty registry")
	}
	srv.repaintPRParent(context.Background(), srv.endpoints["/fix"], prKey, surfaceEnvelope())

	// The queue row names the parent's home, so the card is edited in place.
	sent, edited, _, _ := rec.snapshot()
	if len(sent) != 0 || len(edited) != 1 || edited[0].text != "🔴 acme/widget#181 — fix · blocked" {
		t.Fatalf("the parent must show the lane beside the hold: sent %+v edited %+v", sent, edited)
	}
}

// A run that fails on a dirty worktree ends on the blocked line, on both
// cards. The run's own failed outcome is written first and the block after
// it; the record decides what the cards end on.
func TestDirtyWorktreeFailureEndsOnTheBlockedLine(t *testing.T) {
	c := newHandoffServer(t, fmt.Errorf("%w: worktree at /projects/widget/.worktree/x has uncommitted changes", ErrWorkspaceDirty), PRStateOpen)
	rec := &surfaceRecorder{}
	c.srv.SetSenderWithButtons(func(_ context.Context, _, _ string, text string, _ []channel.Button) (string, error) {
		rec.add(&rec.sent, surfaceMessage{text: text})
		return "parent-1", nil
	})
	c.srv.SetEditorWithButtons(func(_ context.Context, _, _, _ string, text string, _ []channel.Button) error {
		rec.add(&rec.edited, surfaceMessage{text: text})
		return nil
	})
	c.srv.SetSender(func(_ context.Context, _, _ string, text string) (string, error) {
		rec.add(&rec.threadSent, surfaceMessage{text: text})
		return "status-1", nil
	})
	// The PR thread is bound to the PR, so the pinned line has a home.
	c.srv.tasks.LinkPRThread("acme/widget#7", c.srv.tasks.Upsert("acme/widget", "feat/x", "root-1", "thread-pr", TaskPROpened))

	c.post(t, "del-dirty-cards")
	waitForReceipt(t, c.st, store.WebhookStatusFailed)
	waitForBlocked(t, c.st, "acme/widget#7")
	waitForSurfaceSettled(t, rec)
	// The queue row turns blocked before the cards are repainted: read it again.
	row, err := c.st.PRQueueRepo().Get(context.Background(), "acme/widget#7")
	if err != nil || row == nil {
		t.Fatalf("pr row: %v", err)
	}

	sent, edited, _, _ := rec.snapshot()
	// The blocked notice goes to the thread through the parent's sender; the
	// parent is the one-line card.
	var parent []string
	for _, m := range append(sent, edited...) {
		if phaseParentPattern.MatchString(m.text) {
			parent = append(parent, m.text)
		}
	}
	if len(parent) == 0 {
		t.Fatal("the parent was never written")
	}
	// The run's own outcome is written first — the record holds the lane as
	// failed for that moment — and the block, written after, has the last word.
	last := parent[len(parent)-1]
	if !strings.HasPrefix(last, "\U0001F534 acme/widget#7 — fix · blocked") {
		t.Fatalf("the parent must end on the blocked line with its lane, got %q (all: %q)", last, parent)
	}
	if !strings.HasPrefix(row.ThreadStatusBase, "\U0001F4CC Status — \U0001F534 fix · blocked · ACTION: The fix run could not get a clean checkout.") {
		t.Fatalf("the pinned line must end on the blocked line with its lane, got %q (thread sends %q, edited %q)", row.ThreadStatusBase, texts(rec.threadSends()), threadTexts(edited))
	}
}

func texts(msgs []surfaceMessage) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.text)
	}
	return out
}

func threadTexts(msgs []surfaceMessage) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if strings.HasPrefix(m.text, threadStatusPrefix) {
			out = append(out, m.text)
		}
	}
	return out
}
