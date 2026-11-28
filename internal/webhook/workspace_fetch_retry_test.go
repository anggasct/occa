package webhook

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/store"
)

func TestMissingRevisionRetryClass(t *testing.T) {
	err := fmt.Errorf("%w: revision deadbeef not in /repo after fetch", ErrRevisionMissing)
	if got := classifyFailure(err, nil, 2*time.Minute, false); got != failureTransport {
		t.Fatalf("missing revision = %v, want failureTransport", got)
	}
	max, backoffs := retryPolicyFor(failureTransport)
	if max != 2 || len(backoffs) != 3 || backoffs[0] != 30*time.Second || backoffs[1] != 2*time.Minute || backoffs[2] != 10*time.Minute {
		t.Fatalf("transport policy = %d %v, want 2 retries at 30s, 2m and 10m", max, backoffs)
	}
}

func TestSurfaceReopensFailedOnRetry(t *testing.T) {
	srv, st, rec := newSurfaceServer(t)
	ep := srv.endpoints["/review"]
	ctx := context.Background()
	prKey := "acme/widget#181"
	envelope := surfaceEnvelope()

	seedFailedRecord(t, srv, st, prKey, store.StageReview)
	srv.syncPhaseParent(ctx, ep, prKey, envelope, PhaseReview)
	if _, phase, _, ok := srv.prSurfaceState(prKey); !ok || phase != PhaseFailed {
		t.Fatalf("surface phase = %q, want failed", phase)
	}
	if !srv.planRetry(ep, prKey, 0, fmt.Errorf("%w: revision deadbeef not in /repo after fetch", ErrRevisionMissing), &WebhookWorkContext{}, false, false) {
		t.Fatal("missing revision must schedule a retry")
	}

	srv.syncPhaseParent(ctx, ep, prKey, envelope, PhaseReview)
	// The queue row names the parent's home: the failed line and the retry's
	// lane line are both edits in place.
	_, edited, _, _ := rec.snapshot()
	if len(edited) != 2 || edited[1].text != "👀 acme/widget#181 — review" {
		t.Fatalf("a retried failed surface must accept the next phase write: %+v", edited)
	}
	if _, phase, _, ok := srv.prSurfaceState(prKey); !ok || phase != PhaseReview {
		t.Fatalf("surface phase = %q, want review", phase)
	}
}

func TestSurfaceFailedFrozenWithoutRetry(t *testing.T) {
	srv, st, rec := newSurfaceServer(t)
	ep := srv.endpoints["/review"]
	ctx := context.Background()
	prKey := "acme/widget#181"
	envelope := surfaceEnvelope()

	seedFailedRecord(t, srv, st, prKey, store.StageReview)
	srv.syncPhaseParent(ctx, ep, prKey, envelope, PhaseReview)
	srv.syncPhaseParent(ctx, ep, prKey, envelope, PhaseReview)
	// Only the failed line itself was written; the lane write was refused.
	if _, edited, _, _ := rec.snapshot(); len(edited) != 1 || edited[0].text != "❌ acme/widget#181 — review · failed" {
		t.Fatalf("a failed surface must stay frozen without a retry: %+v", edited)
	}
	if _, phase, _, ok := srv.prSurfaceState(prKey); !ok || phase != PhaseFailed {
		t.Fatalf("surface phase = %q, want failed", phase)
	}
}
