package webhook

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/anggasct/occa/internal/store"
)

// A PR surface shows two things: the lane (review, fix, merge, …) and, when
// the record holds the lane, why it is not moving. blocked and failed are
// never a phase a lane writes. The queue row and the newest stage run decide
// them, and every card is written from that record.

// unblockedAsk is the ask on the pinned line after an operator lifted a block
// and nothing is about to run.
const unblockedAsk = "unblocked — press Retry to run it"

type surfaceView struct {
	lane Phase
	held Phase
}

// phase is what the freeze and age rules decide on: the hold when there is
// one, else the lane.
func (v surfaceView) phase() Phase {
	if v.held != "" {
		return v.held
	}
	return v.lane
}

// text is the phase part of a card line: "fix · blocked", "review · failed",
// or the lane alone.
func (v surfaceView) text() string {
	switch {
	case v.lane == "":
		return string(v.held)
	case v.held == "":
		return string(v.lane)
	}
	return string(v.lane) + " · " + string(v.held)
}

// head is the icon and the phase part of a pinned line.
func (v surfaceView) head(icons map[string]string) string {
	return PhaseIcon(v.phase(), icons) + " " + v.text()
}

func isHeld(phase Phase) bool {
	return phase == PhaseBlocked || phase == PhaseFailed
}

// viewOf is the view of a phase a caller names, the way a card shows it: a
// held phase keeps the lane beside it when the caller knows the lane.
func viewOf(phase, lane Phase) surfaceView {
	if !isHeld(phase) {
		return surfaceView{lane: phase}
	}
	if lane == phase {
		lane = ""
	}
	return surfaceView{lane: lane, held: phase}
}

// FormatSurfaceParent is the first part of a channel parent: icon, PR and the
// view's phase part.
func FormatSurfaceParent(repo, prNumber string, v surfaceView, icons map[string]string) string {
	head := strings.TrimSpace(repo)
	if number := strings.TrimSpace(prNumber); number != "" {
		if head != "" {
			head += "#"
		}
		head += number
	}
	return PhaseIcon(v.phase(), icons) + " " + head + " — " + v.text()
}

// failedTaskStatus is the pinned line of a task thread whose run failed. A
// task thread is not a PR surface: it has no record to project from.
func failedTaskStatus(action string) ThreadStatusUpdate {
	return ThreadStatusUpdate{Phase: PhaseFailed, Action: action}
}

// registryLane is the lane the registry holds for a PR surface, "" when it
// holds none or only a hold.
func (s *Server) registryLane(prKey string) Phase {
	if s == nil || s.tasks == nil {
		return ""
	}
	lane, _ := s.tasks.SurfaceLane(prKey)
	return lane
}

// surfaceLaneHeld is what the cards of a PR show when a lane writes them: the
// lane — the caller's, else the registry's, else the record's — and the hold
// the record puts on it. A merged surface is never held.
func (s *Server) surfaceLaneHeld(ctx context.Context, prKey string, lane Phase) surfaceView {
	if isHeld(lane) {
		lane = ""
	}
	if lane == "" {
		lane = s.registryLane(prKey)
	}
	var row *store.PRRun
	if s.prQueues != nil && strings.TrimSpace(prKey) != "" {
		if r, err := s.prQueues.Get(ctx, prKey); err == nil {
			row = r
		}
	}
	if lane == "" {
		lane = s.recordLane(ctx, prKey, row)
	}
	if lane == PhaseMerged {
		return surfaceView{lane: lane}
	}
	return surfaceView{lane: lane, held: s.recordHeld(ctx, prKey, row)}
}

// recordLane reads the lane from the record: the stage of the newest run,
// else the kind the queue row is working on.
func (s *Server) recordLane(ctx context.Context, prKey string, row *store.PRRun) Phase {
	if run, ok := s.latestStageRun(ctx, prKey); ok && run != nil {
		if lane, ok := laneOfStage(run.Stage); ok {
			return lane
		}
	}
	if row != nil {
		return laneOfKind(row.ActiveKind)
	}
	return ""
}

func laneOfStage(stage store.Stage) (Phase, bool) {
	switch stage {
	case store.StageReview:
		return PhaseReview, true
	case store.StageFix:
		return PhaseFix, true
	case store.StageMerge:
		return PhaseMerge, true
	}
	return "", false
}

// laneOfKind maps the kind a queue row works on to its lane. Anything else —
// a dispatch, a custom workflow, nothing — names no lane.
func laneOfKind(kind string) Phase {
	if lane, ok := laneOfStage(store.Stage(strings.ToLower(strings.TrimSpace(kind)))); ok {
		return lane
	}
	return ""
}

// recordHeld reads the hold the record puts on a PR: blocked while its queue
// row is blocked; failed when the newest run failed and nothing retries it.
func (s *Server) recordHeld(ctx context.Context, prKey string, row *store.PRRun) Phase {
	if s == nil || strings.TrimSpace(prKey) == "" {
		return ""
	}
	if row == nil && s.prQueues != nil {
		if r, err := s.prQueues.Get(ctx, prKey); err == nil {
			row = r
		}
	}
	if row != nil && row.Status == store.PRStatusBlocked {
		return PhaseBlocked
	}
	if s.runRetrying(prKey, row) {
		return ""
	}
	if s.recordFailed(ctx, prKey) {
		return PhaseFailed
	}
	return ""
}

// recordFailed reports whether the newest run of a PR failed. Without a
// recorded run the latest settled delivery stands in, so a run that failed
// before it was recorded still reads as failed.
func (s *Server) recordFailed(ctx context.Context, prKey string) bool {
	run, ok := s.latestStageRun(ctx, prKey)
	if !ok {
		return false
	}
	if run == nil {
		return s.settlementFailed(ctx, prKey)
	}
	return run.State == store.StageStateFailed
}

// latestStageRun reads the newest stage run of a PR for the surface. A store
// that fails, or panics, must never fail the delivery that renders a card, so
// it reports no run instead. ok is false only when the read cannot be trusted.
func (s *Server) latestStageRun(ctx context.Context, prKey string) (run *store.StageRun, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Warn("webhook: surface record read panicked", "pr_key", prKey, "panic", r)
			run, ok = nil, false
		}
	}()
	repo := s.actionRepo()
	if repo == nil {
		return nil, true
	}
	run, err := repo.LatestRun(ctx, prKey)
	if errors.Is(err, store.ErrNotFound) {
		return nil, true
	}
	if err != nil {
		slog.Warn("webhook: surface record read failed", "pr_key", prKey, "error", err)
		return nil, false
	}
	return run, true
}

func (s *Server) settlementFailed(ctx context.Context, prKey string) bool {
	if s.deliveries == nil {
		return false
	}
	last, err := s.deliveries.LatestSettledForPR(ctx, prKey)
	return err == nil && last != nil && last.Status == store.WebhookStatusFailed
}

// runRetrying reports whether a retry of the PR is waiting to start: a hold
// of failed would then describe an attempt that is already being replaced.
// The run writing its own outcome is in flight, not a retry, and does not
// count.
func (s *Server) runRetrying(prKey string, row *store.PRRun) bool {
	if row != nil && row.NextRetryAt != 0 {
		return true
	}
	d := s.liveDispatcher(prKey)
	return d != nil && (d.isBackingOff() || d.queueLen() > 0)
}

// surfaceReopenedForRetry reports whether a terminal surface was reopened by
// an operator action, so the next lane write may edit it.
func surfaceReopenedForRetry(tasks *TaskThreadRegistry, prKey string, phase Phase) bool {
	if !isHeld(phase) {
		return false
	}
	return tasks.SurfaceReopened(prKey)
}

// reopenFailedSurfaceForRun unfreezes a card left on failed when a new run of
// the PR starts: a failed run is over, and the card must show the run that
// replaced it. A blocked PR stays frozen until the operator acts.
func (s *Server) reopenFailedSurfaceForRun(prKey string) {
	if s.currentSurfacePhase(prKey) != PhaseFailed {
		return
	}
	if s.prQueues != nil {
		if row, err := s.prQueues.Get(context.Background(), prKey); err == nil && row != nil && row.Status == store.PRStatusBlocked {
			return
		}
	}
	s.reopenPRSurface(prKey)
}

// repaintReleasedSurface redraws the cards of a PR whose block was lifted and
// that is left with nothing to run: the parent shows the lane again, and the
// pinned line asks for a Retry.
func (s *Server) repaintReleasedSurface(ctx context.Context, prKey string) {
	s.repaintReleasedParent(ctx, prKey)
	s.askRetryOnPinnedLine(ctx, prKey)
}

// repaintReleasedParent redraws the channel parent of a PR whose block was
// lifted, so it stops saying blocked the moment the queue row does. It runs
// before the action enqueues its own work, so a run that follows paints over
// it as usual.
func (s *Server) repaintReleasedParent(ctx context.Context, prKey string) {
	if s == nil || strings.TrimSpace(prKey) == "" || s.tasks == nil {
		return
	}
	view := s.surfaceLaneHeld(ctx, prKey, "")
	if view.phase() == "" {
		return
	}
	ep, ok := s.endpointForPR(prKey, view.lane)
	if !ok {
		return
	}
	repo, prNumber, _ := splitPRKey(prKey)
	envelope := WebhookEnvelope{"repository": repo, "pr_number": prNumber}
	if rec, ok := s.tasks.ResolvePRThread(prKey); ok {
		envelope["head_branch"] = strings.TrimSpace(rec.Branch)
	}
	if detail, ok := s.tasks.SurfaceDetail(prKey); ok {
		envelope["pr_url"] = strings.TrimSpace(detail.PRURL)
	}
	s.repaintPRParent(ctx, ep, prKey, envelope)
}

// askRetryOnPinnedLine writes the pinned line of a PR that was unblocked and
// has nothing to run. A lane about to start writes the line itself, so the
// ask is left out while work is active or queued.
func (s *Server) askRetryOnPinnedLine(ctx context.Context, prKey string) {
	if s == nil || strings.TrimSpace(prKey) == "" || s.tasks == nil {
		return
	}
	if busy := s.prDispatchState(prKey); busy.activeKind != "" || busy.queued > 0 {
		return
	}
	view := s.surfaceLaneHeld(ctx, prKey, "")
	if view.phase() == "" {
		return
	}
	ep, ok := s.endpointForPR(prKey, view.lane)
	if !ok {
		return
	}
	threadID := ""
	if rec, ok := s.tasks.ResolvePRThread(prKey); ok {
		threadID = strings.TrimSpace(rec.ThreadID)
	}
	if threadID == "" {
		return
	}
	repo, _, _ := splitPRKey(prKey)
	s.ensureThreadStatus(ctx, ep.Platform, ep.ChannelID, threadID, repo, "", prKey, ThreadStatusUpdate{
		Phase:  view.phase(),
		Lane:   view.lane,
		Action: unblockedAsk,
	})
}
