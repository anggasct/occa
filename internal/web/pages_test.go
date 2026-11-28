package web

import (
	"net/http"
	"strings"
	"testing"

	"github.com/anggasct/occa/internal/webhook"
)

func testRows() []webhook.InboxRow {
	return []webhook.InboxRow{{
		WorkItemID: "anggasct/occa#211", Repo: "anggasct/occa", Number: 211,
		Title: "feat(webhook): live run age", Stage: "fix", Attempt: 2, State: "blocked",
		BlockerCode: "ci_red", BlockerSentence: "CI red at a9e3d95", PrimaryAction: "fix_ci", AgeSeconds: 843,
	}}
}

func testDetail() *webhook.WorkItemDetailView {
	return &webhook.WorkItemDetailView{
		Item:    webhook.WorkItemSummary{ID: "anggasct/occa#211", Kind: "pull_request", SpecRef: "issue:anggasct/occa#204", State: "open"},
		Phases:  webhook.PhaseSummary{Phase: "fix", Attempt: 2, State: "blocked", BlockerCode: "ci_red"},
		Stages:  []webhook.StageRunView{{ID: 41, Stage: "fix", Attempt: 2, State: "blocked", BlockerCode: "ci_red", BlockerDetail: "CI red at a9e3d95", ManualRetryCount: 3, StartedAt: 1792861273}},
		Actions: []string{"retry", "skip_stage"},
	}
}

func TestInboxPageRanksAndEscapesRows(t *testing.T) {
	rows := testRows()
	rows[0].Title = `<script>alert("x")</script>`
	s := newTestServer(&fakeControl{inboxRows: rows})
	rec := doReq(t, s, "GET", "/", "", bearerHeaders())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("status/content-type %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	if !strings.Contains(rec.Header().Get("Content-Security-Policy"), "default-src 'self'") {
		t.Fatalf("missing CSP: %q", rec.Header().Get("Content-Security-Policy"))
	}
	body := rec.Body.String()
	for _, want := range []string{"Needs you", "anggasct/occa#211", "fix · try 2", "CI red at a9e3d95", "fix_ci", `&lt;script&gt;`} {
		if !strings.Contains(body, want) {
			t.Fatalf("inbox missing %q in %s", want, body)
		}
	}
	if strings.Contains(body, `<script>alert("x")</script>`) {
		t.Fatal("row title was not escaped")
	}
}

func TestWorkItemPageActionSheet(t *testing.T) {
	s := newTestServer(&fakeControl{detail: testDetail()})
	rec := doReq(t, s, "GET", "/w/anggasct%2Focca%23211?act=retry", "", bearerHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{"Stage timeline", "CI red at a9e3d95", "data-action=\"retry\"", "Reason (required)", "https://github.com/anggasct/occa/pull/211", "https://github.com/anggasct/occa/issues/204"} {
		if !strings.Contains(body, want) {
			t.Fatalf("item page missing %q", want)
		}
	}
}

func TestWorkItemPageNotFound(t *testing.T) {
	s := newTestServer(&fakeControl{})
	rec := doReq(t, s, "GET", "/w/anggasct%2Focca%23999", "", bearerHeaders())
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "Work item not found.") {
		t.Fatalf("status/body %d %s", rec.Code, rec.Body.String())
	}
}

func TestBoardAndActivityPages(t *testing.T) {
	s := newTestServer(&fakeControl{
		inboxRows: testRows(),
		activity:  []webhook.ActivityEntry{{At: 1792864000, Kind: "action", WorkItemID: "anggasct/occa#211", Action: "retry", Actor: "owner", State: "accepted", Sentence: "Re-running the stage."}},
	})
	board := doReq(t, s, "GET", "/board", "", bearerHeaders())
	if board.Code != http.StatusOK || !strings.Contains(board.Body.String(), "anggasct/occa#211") {
		t.Fatalf("board %d %s", board.Code, board.Body.String())
	}
	activity := doReq(t, s, "GET", "/activity", "", bearerHeaders())
	if activity.Code != http.StatusOK || !strings.Contains(activity.Body.String(), "Re-running the stage.") {
		t.Fatalf("activity %d %s", activity.Code, activity.Body.String())
	}
}

func TestPagesRequireAuthentication(t *testing.T) {
	s := newTestServer(&fakeControl{})
	for _, path := range []string{"/", "/w/x", "/board", "/activity"} {
		rec := doReq(t, s, "GET", path, "", nil)
		if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "Pair operator device") {
			t.Fatalf("%s: status/body %d %s", path, rec.Code, rec.Body.String())
		}
	}
}

func TestEmbeddedStaticAssets(t *testing.T) {
	s := newTestServer(&fakeControl{})
	for path, contentType := range map[string]string{
		"/static/app.css": "text/css",
		"/static/app.js":  "text/javascript",
	} {
		rec := doReq(t, s, "GET", path, "", bearerHeaders())
		if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), contentType) || rec.Body.Len() == 0 {
			t.Fatalf("%s: status/type/len %d %q %d", path, rec.Code, rec.Header().Get("Content-Type"), rec.Body.Len())
		}
	}
	rec := doReq(t, s, "GET", "/static/secret", "", bearerHeaders())
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown static asset status %d", rec.Code)
	}
}

func TestGatedActionSheetReasonNeverEmpty(t *testing.T) {
	detail := testDetail()
	detail.Stages[0].BlockerDetail = ""
	detail.Stages[0].BlockerCode = ""
	resp := toDetailResponse(detail)
	for _, action := range []string{webhook.ActionRetry, webhook.ActionReject, webhook.ActionSkipStage, webhook.ActionMergeNow, webhook.ActionCleanWorkspace} {
		if action == webhook.ActionRetry {
			resp.Stages[0].ManualRetryCount = 3
		}
		sheet := sheetForAction(action, &resp)
		if sheet.RequiresReason && sheet.Reason == "" {
			t.Fatalf("%s reason empty", action)
		}
	}
}
