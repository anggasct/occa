package web

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/webhook"
)

type sseFrame struct {
	id    string
	event string
	data  string
}

func readSSEFrame(r *bufio.Reader) (sseFrame, error) {
	var f sseFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return f, err
		}
		line = strings.TrimSuffix(line, "\n")
		if line == "" {
			return f, nil
		}
		if strings.HasPrefix(line, "id: ") {
			f.id = strings.TrimPrefix(line, "id: ")
		}
		if strings.HasPrefix(line, "event: ") {
			f.event = strings.TrimPrefix(line, "event: ")
		}
		if strings.HasPrefix(line, "data: ") {
			f.data = strings.TrimPrefix(line, "data: ")
		}
	}
}

type sseFrameResult struct {
	frame sseFrame
	err   error
}

func streamSSEFrames(reader *bufio.Reader) <-chan sseFrameResult {
	ch := make(chan sseFrameResult, 8)
	go func() {
		defer close(ch)
		for {
			frame, err := readSSEFrame(reader)
			if err != nil {
				ch <- sseFrameResult{err: err}
				return
			}
			ch <- sseFrameResult{frame: frame}
		}
	}()
	return ch
}

func openEvents(t *testing.T, base, lastID string) (*http.Response, *bufio.Reader) {
	t.Helper()
	req, err := http.NewRequest("GET", base+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer secret-token")
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("open events: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		t.Fatalf("events status %d", resp.StatusCode)
	}
	if resp.Header.Get("X-Accel-Buffering") != "no" || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("sse headers: %v", resp.Header)
	}
	return resp, bufio.NewReader(resp.Body)
}

func TestEventsReconnectEmitsOneSnapshotWithoutHistory(t *testing.T) {
	fc := &fakeControl{inboxRows: testRows()}
	s := newTestServer(fc)
	ts := httptest.NewServer(s.httpSrv.Handler)
	defer ts.Close()

	resp, reader := openEvents(t, ts.URL, "")
	first, err := readSSEFrame(reader)
	if err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if first.event != "snapshot" {
		t.Fatalf("first event %q", first.event)
	}
	_ = resp.Body.Close()

	changed := testRows()
	changed[0].State = "running"
	changed[0].BlockerSentence = ""
	fc.setInboxRows(changed)

	resp, reader = openEvents(t, ts.URL, first.id)
	defer func() { _ = resp.Body.Close() }()
	reconnect, err := readSSEFrame(reader)
	if err != nil {
		t.Fatalf("reconnect frame: %v", err)
	}
	if reconnect.event != "snapshot" {
		t.Fatalf("reconnect event %q, want one snapshot before live deltas", reconnect.event)
	}
	var snap snapshotPayload
	if err := json.Unmarshal([]byte(reconnect.data), &snap); err != nil {
		t.Fatalf("snapshot json: %v", err)
	}
	if len(snap.Rows) != 1 || snap.Rows[0].State != "running" {
		t.Fatalf("snapshot did not capture disconnected mutation: %+v", snap.Rows)
	}

	type frameResult struct {
		frame sseFrame
		err   error
	}
	ch := make(chan frameResult, 1)
	go func() {
		frame, err := readSSEFrame(reader)
		ch <- frameResult{frame: frame, err: err}
	}()
	select {
	case got := <-ch:
		if got.err == nil && (got.frame.event == "snapshot" || got.frame.event == "item.updated") {
			t.Fatalf("historical frame replayed after reconnect: %+v", got.frame)
		}
	case <-time.After(150 * time.Millisecond):
	}
}

func TestGetRoutesDoNotFireMutations(t *testing.T) {
	fc := &fakeControl{inboxRows: testRows(), detail: testDetail(), outcome: &webhook.ActionOutcome{ActionID: 9}, activity: []webhook.ActivityEntry{}}
	s := newTestServer(fc)
	paths := []string{
		"/",
		"/board",
		"/activity",
		"/w/anggasct%2Focca%23211",
		"/w/anggasct%2Focca%23211?act=retry",
		"/api/v1/inbox",
		"/api/v1/work-items/anggasct%2Focca%23211",
		"/api/v1/actions/9",
		"/static/app.css",
		"/static/app.js",
	}
	for _, path := range paths {
		rec := doReq(t, s, "GET", path, "", bearerHeaders())
		if rec.Code >= http.StatusInternalServerError {
			t.Fatalf("%s: status %d body %s", path, rec.Code, rec.Body.String())
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("GET", "/events", nil).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	s.httpSrv.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/events status %d body %s", rec.Code, rec.Body.String())
	}
	if got := fc.fireCallCount(); got != 0 {
		t.Fatalf("GET routes fired %d mutations", got)
	}
}

func TestEventsRequiresAuthentication(t *testing.T) {
	s := newTestServer(&fakeControl{})
	rec := doReq(t, s, "GET", "/events", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Result().Body)
	if !strings.Contains(string(body), "unauthenticated") {
		t.Fatalf("body %s", body)
	}
}

func TestEventsEmitTypedStageAndActionDeltas(t *testing.T) {
	fc := &fakeControl{inboxRows: testRows()}
	s := newTestServer(fc)
	s.pollEvery = 20 * time.Millisecond
	ts := httptest.NewServer(s.httpSrv.Handler)
	defer ts.Close()

	resp, reader := openEvents(t, ts.URL, "")
	defer func() { _ = resp.Body.Close() }()
	if frame, err := readSSEFrame(reader); err != nil || frame.event != "snapshot" {
		t.Fatalf("initial frame %+v %v", frame, err)
	}

	changed := testRows()
	changed[0].State = "running"
	changed[0].BlockerCode = ""
	changed[0].BlockerSentence = ""
	fc.setInboxRows(changed)

	frames := streamSSEFrames(reader)
	stageSeen := false
	deadline := time.After(2 * time.Second)
	for !stageSeen {
		select {
		case got, ok := <-frames:
			if !ok {
				t.Fatal("event stream closed before stage delta")
			}
			if got.err != nil {
				t.Fatalf("read stage delta: %v", got.err)
			}
			stageSeen = got.frame.event == "stage_run.updated"
		case <-deadline:
			t.Fatal("timed out waiting for stage_run.updated")
		}
	}

	s.PublishActionOutcome(webhook.ActionOutcome{ActionID: 9, Action: "retry", Actor: "owner", Accepted: true, Sentence: "Re-running the stage."})
	for {
		got, ok := <-frames
		if !ok {
			t.Fatal("event stream closed before action result")
		}
		if got.err != nil {
			t.Fatalf("read action delta: %v", got.err)
		}
		if got.frame.event != "action.result" {
			continue
		}
		var outcome actionResultResponse
		if err := json.Unmarshal([]byte(got.frame.data), &outcome); err != nil {
			t.Fatalf("action json: %v", err)
		}
		if outcome.ActionID != 9 || outcome.Result != "accepted" {
			t.Fatalf("action result %+v", outcome)
		}
		return
	}
}
