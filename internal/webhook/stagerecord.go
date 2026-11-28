package webhook

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/store"
)

const (
	interruptedByRestart = "interrupted by restart"
	appRestartedDetail   = "app restarted"
	abandonedDetail      = "abandoned"
	stageTriggerPrefix   = "delivery:"
	diskFloorMark        = "disk below floor"
	// One write per run per second: a write per streamed token would flood
	// the single-writer store.
	stageHeartbeatEvery = time.Second
)

// stageRecorder writes one stage run per executed lane attempt. It only
// records: every store error is logged and the delivery goes on unchanged.
type stageRecorder struct {
	repo store.StageRepo
	now  func() time.Time

	mu      sync.Mutex
	byRun   map[string]*stageAttempt
	byPRKey map[string]*stageAttempt
	queued  map[string]*pendingSlot
	seq     int64
}

// pendingSlot follows one queued delivery while its admission is decided off
// the request path. An end that arrives before the decision is kept and
// applied once the pending run is written, so the record never depends on
// which of the two ran first.
type pendingSlot struct {
	decided chan struct{}
	prKey   string
	stage   store.Stage
	seq     int64

	mu      sync.Mutex
	done    bool
	runID   int64
	outcome *pendingOutcome
}

type pendingOutcome struct {
	state  store.StageState
	code   store.BlockerCode
	detail string
}

type stageAttempt struct {
	runID      int64
	prKey      string
	endpoint   string
	deliveryID string
	block      *stageBlock
	lastBeat   time.Time
}

type stageBlock struct {
	code   store.BlockerCode
	detail string
}

func newStageRecorder(repo store.StageRepo) *stageRecorder {
	return &stageRecorder{repo: repo, now: time.Now, byRun: map[string]*stageAttempt{}, byPRKey: map[string]*stageAttempt{}, queued: map[string]*pendingSlot{}}
}

func stageForWorkflow(workflow string) (store.Stage, bool) {
	switch {
	case isReviewWorkflow(workflow):
		return store.StageReview, true
	case isFixWorkflow(workflow):
		return store.StageFix, true
	case strings.EqualFold(strings.TrimSpace(workflow), "merge"):
		return store.StageMerge, true
	}
	return "", false
}

func stageRunKey(endpoint, deliveryID string) string {
	return endpoint + "/" + deliveryID
}

// blockerCodeFor maps a stored block reason to its blocker code. The checks
// follow describeBlock so the code and the operator copy never disagree.
func blockerCodeFor(reason string) (store.BlockerCode, bool) {
	reason = strings.TrimSpace(reason)
	switch {
	case strings.Contains(reason, " made no change"):
		return store.BlockerAgentNoCommit, true
	case strings.Contains(reason, notAutoRetryableMark):
		return store.BlockerGateFailed, true
	case strings.Contains(reason, " stopped on a provider limit"):
		return store.BlockerProviderLimit, true
	case strings.Contains(reason, " stopped on a denied permission"):
		return store.BlockerAuthDenied, true
	case strings.Contains(reason, " could not get its worktree"):
		return store.BlockerWorkspaceDirty, true
	case strings.Contains(reason, diskFloorMark):
		return store.BlockerQuotaExceeded, true
	case strings.HasPrefix(reason, "live PR state unresolvable"):
		return store.BlockerGitHubUnreachable, true
	case strings.HasPrefix(reason, "auto-fix storm cap"):
		return store.BlockerRetriesExhausted, true
	case strings.HasPrefix(reason, "merge starved"):
		return store.BlockerMergeStarved, true
	case reasonRetriesRe.MatchString(reason):
		return store.BlockerRetriesExhausted, true
	case reason == interruptedByRestart:
		return store.BlockerTimeout, true
	}
	return "", false
}

func (r *stageRecorder) warn(op, endpoint, prKey, deliveryID string, err error) {
	slog.Warn("stage: record failed", "op", op, "endpoint", endpoint, "pr_key", prKey, "delivery_id", deliveryID, "error", err)
}

func (r *stageRecorder) ensureWorkItem(ctx context.Context, prKey string) error {
	repo, number, _ := splitPRKey(prKey)
	n, err := strconv.Atoi(number)
	if err != nil {
		return err
	}
	return r.repo.UpsertWorkItem(ctx, store.WorkItem{ID: prKey, Repo: repo, Number: n, Kind: store.WorkItemPullRequest})
}

func (r *stageRecorder) start(ctx context.Context, ep config.EndpointConfig, workCtx *WebhookWorkContext) {
	if r == nil || workCtx == nil {
		return
	}
	stage, ok := stageForWorkflow(ep.Workflow)
	prKey := strings.TrimSpace(workCtx.PRKey)
	if !ok || prKey == "" {
		return
	}
	pendingID := r.takePending(stageRunKey(ep.Name, workCtx.DeliveryID))
	if err := r.ensureWorkItem(ctx, prKey); err != nil {
		r.warn("start", ep.Name, prKey, workCtx.DeliveryID, err)
		return
	}
	runID, err := r.promoteOrStart(ctx, pendingID, store.StageRunStart{
		WorkItemID:    prKey,
		Stage:         stage,
		TriggeredBy:   stageTriggerPrefix + stageRunKey(ep.Name, workCtx.DeliveryID),
		WorkspacePath: workCtx.Worktree,
		DeliveryID:    workCtx.DeliveryID,
		ManualTrigger: isManualTriggerDelivery(workCtx.DeliveryID),
	})
	if err != nil {
		r.warn("start", ep.Name, prKey, workCtx.DeliveryID, err)
		return
	}
	a := &stageAttempt{runID: runID, prKey: prKey, endpoint: ep.Name, deliveryID: workCtx.DeliveryID}
	r.mu.Lock()
	r.byRun[stageRunKey(ep.Name, workCtx.DeliveryID)] = a
	r.byPRKey[prKey] = a
	r.mu.Unlock()
}

func (r *stageRecorder) noteAgent(ctx context.Context, endpoint string, workCtx *WebhookWorkContext) {
	if r == nil || workCtx == nil || (workCtx.SessionID == "" && workCtx.AgentPID == 0) {
		return
	}
	r.mu.Lock()
	a := r.byRun[stageRunKey(endpoint, workCtx.DeliveryID)]
	r.mu.Unlock()
	if a == nil {
		return
	}
	if err := r.repo.SetRunAgent(ctx, a.runID, workCtx.SessionID, workCtx.AgentPID); err != nil {
		r.warn("agent", a.endpoint, a.prKey, a.deliveryID, err)
	}
}

func (r *stageRecorder) heartbeat(ctx context.Context, endpoint, deliveryID string) {
	if r == nil {
		return
	}
	now := r.now()
	r.mu.Lock()
	a := r.byRun[stageRunKey(endpoint, deliveryID)]
	if a == nil || (!a.lastBeat.IsZero() && now.Sub(a.lastBeat) < stageHeartbeatEvery) {
		r.mu.Unlock()
		return
	}
	a.lastBeat = now
	r.mu.Unlock()
	// A beat racing the end of the run finds it no longer running.
	if err := r.repo.Heartbeat(ctx, a.runID, now); err != nil && !errors.Is(err, store.ErrStageRunNotRunning) {
		r.warn("heartbeat", a.endpoint, a.prKey, a.deliveryID, err)
	}
}

func (r *stageRecorder) detach(key string) *stageAttempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := r.byRun[key]
	if a != nil {
		delete(r.byRun, key)
		if r.byPRKey[a.prKey] == a {
			delete(r.byPRKey, a.prKey)
		}
	}
	return a
}

// block notes the blocker of the PR's running attempt. It is written when the
// attempt ends as a failure, so an attempt that still completes stays done.
// With no attempt running the block fired before any run started, so the
// blocked attempt is recorded at once.
func (r *stageRecorder) block(ctx context.Context, prKey string, stage store.Stage, reason string) {
	r.blockAt(ctx, prKey, stage, reason, "")
}

// blockAt is block for a reason about one worktree, whose path is kept on the
// blocked attempt.
func (r *stageRecorder) blockAt(ctx context.Context, prKey string, stage store.Stage, reason, workspacePath string) {
	if r == nil {
		return
	}
	prKey = strings.TrimSpace(prKey)
	code, ok := blockerCodeFor(reason)
	r.mu.Lock()
	a := r.byPRKey[prKey]
	if a != nil {
		a.block = &stageBlock{code: code, detail: reason}
	}
	r.mu.Unlock()
	if a != nil {
		if !ok {
			slog.Warn("stage: block reason has no blocker code", "endpoint", a.endpoint, "pr_key", a.prKey, "delivery_id", a.deliveryID, "reason", reason)
		}
		return
	}
	if stage == "" || prKey == "" {
		return
	}
	if !ok {
		slog.Warn("stage: block reason has no blocker code", "pr_key", prKey, "reason", reason)
	}
	if err := r.ensureWorkItem(ctx, prKey); err != nil {
		r.warn("block", "", prKey, "", err)
		return
	}
	b := store.StageRunBlock{WorkItemID: prKey, Stage: stage, Code: code, Detail: reason, WorkspacePath: workspacePath}
	if r.blockPending(ctx, b) {
		return
	}
	if _, err := r.repo.StartBlockedRun(ctx, b); err != nil {
		r.warn("block", "", prKey, "", err)
	}
}

func (r *stageRecorder) attach(ctx context.Context, fallback store.StageRunBlock, in store.StageInput) (store.StageInput, bool, error) {
	if err := r.ensureWorkItem(ctx, fallback.WorkItemID); err != nil {
		return store.StageInput{}, false, err
	}
	return r.repo.AttachInput(ctx, fallback, in)
}

func (r *stageRecorder) finish(ctx context.Context, endpoint, deliveryID string, state store.StageState, detail string) {
	if r == nil {
		return
	}
	a := r.detach(stageRunKey(endpoint, deliveryID))
	if a == nil {
		if state == store.StageStateSkipped || state == store.StageStateCancelled {
			r.endPending(ctx, endpoint, deliveryID, state, detail)
		}
		return
	}
	var err error
	if state == store.StageStateFailed && a.block != nil {
		err = r.repo.MarkBlocked(ctx, a.runID, a.block.code, a.block.detail)
	} else {
		err = r.repo.EndRun(ctx, a.runID, state, detail)
	}
	if err != nil {
		r.warn("finish", a.endpoint, a.prKey, a.deliveryID, err)
	}
}

func (r *stageRecorder) closeWorkItem(ctx context.Context, prKey string, state store.WorkItemState) {
	if r == nil || strings.TrimSpace(prKey) == "" {
		return
	}
	if err := r.repo.SetWorkItemState(ctx, strings.TrimSpace(prKey), state); err != nil && !errors.Is(err, store.ErrNotFound) {
		r.warn("work item", "", prKey, "", err)
	}
}

// recoverInterrupted runs at start: occa drives every agent turn, so a run
// still running belongs to the previous process and nothing resumes it in place.
func (r *stageRecorder) recoverInterrupted(ctx context.Context) {
	if r == nil {
		return
	}
	runs, err := r.repo.ListRunning(ctx)
	if err != nil {
		r.warn("recover", "", "", "", err)
		return
	}
	for _, run := range runs {
		if err := r.repo.MarkBlocked(ctx, run.ID, store.BlockerTimeout, appRestartedDetail); err != nil {
			r.warn("recover", "", run.WorkItemID, "", err)
			continue
		}
		slog.Warn("stage: run interrupted by restart", "stage_run_id", run.ID, "work_item_id", run.WorkItemID, "stage", string(run.Stage), "attempt", run.Attempt)
	}
}

func (r *stageRecorder) abandon(ctx context.Context, endpoint, deliveryID string) {
	if r == nil {
		return
	}
	key := stageRunKey(endpoint, deliveryID)
	r.detach(key)
	runs, err := r.repo.ListRunning(ctx)
	if err != nil {
		r.warn("abandon", endpoint, "", deliveryID, err)
		return
	}
	for _, run := range runs {
		if run.TriggeredBy != stageTriggerPrefix+key {
			continue
		}
		if err := r.repo.MarkBlocked(ctx, run.ID, store.BlockerTimeout, abandonedDetail); err != nil {
			r.warn("abandon", endpoint, run.WorkItemID, deliveryID, err)
		}
	}
}
