package webhook

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/relay"
	"github.com/anggasct/occa/internal/store"
)

type failureClass int

const (
	failureModel failureClass = iota
	failureStall
	failureTimeout
	failureTransport
	failureBuild
	failureNoWork
	failurePermission
	failurePush
	failurePRCreate
	failureProviderLimit
	failureReviewNotPosted
)

func (c failureClass) label() string {
	switch c {
	case failureStall:
		return "provider stall"
	case failureTimeout:
		return "timeout"
	case failureTransport:
		return "transport error"
	case failureBuild:
		return "build/test failure"
	case failureNoWork:
		return "no work in lease"
	case failurePermission:
		return "permission denied"
	case failurePush:
		return "push failed"
	case failurePRCreate:
		return "pr create failed"
	case failureProviderLimit:
		return "provider limit"
	case failureReviewNotPosted:
		return "review not posted"
	default:
		return "model error"
	}
}

// retryPolicyFor is the automatic retry budget per failure class: a run
// chain gets two retries, 30 s and then 2 m apart. A failure outside the
// list is never retried on its own and is blocked for the operator at once.
func retryPolicyFor(class failureClass) (int, []time.Duration) {
	switch class {
	case failureStall, failureTimeout, failureNoWork, failureModel, failureTransport, failurePush, failurePRCreate, failureReviewNotPosted:
		return 2, []time.Duration{30 * time.Second, 2 * time.Minute, 10 * time.Minute}
	default:
		return 0, nil
	}
}

func (s *Server) retryPolicyFor(class failureClass) (int, []time.Duration) {
	if s.retryBackoffs != nil {
		if backoffs, ok := s.retryBackoffs[class]; ok {
			max, _ := retryPolicyFor(class)
			return max, backoffs
		}
	}
	return retryPolicyFor(class)
}

func isStallProgress(progress relay.TurnProgress, stallFreshness time.Duration) bool {
	if progress.DeltaCount == 0 {
		return true
	}
	if stallFreshness > 0 && !progress.LastDeltaAt.IsZero() && time.Since(progress.LastDeltaAt) >= stallFreshness {
		return true
	}
	return false
}

func classifyFailure(execErr error, workCtx *WebhookWorkContext, stallFreshness time.Duration, timedOut bool) failureClass {
	if errors.Is(execErr, errNoWorkInLease) {
		return failureNoWork
	}
	if errors.Is(execErr, relay.ErrWebhookPermissionDenied) {
		return failurePermission
	}
	if errors.Is(execErr, relay.ErrWebhookProviderLimit) {
		return failureProviderLimit
	}
	if errors.Is(execErr, errReviewNotPosted) {
		return failureReviewNotPosted
	}
	if errors.Is(execErr, ErrRevisionMissing) {
		return failureTransport
	}
	if timedOut {
		var progress relay.TurnProgress
		if workCtx != nil {
			progress = workCtx.Progress
		}
		if isStallProgress(progress, stallFreshness) {
			return failureStall
		}
		return failureTimeout
	}
	if errors.Is(execErr, relay.ErrStreamFailed) ||
		errors.Is(execErr, relay.ErrStreamRead) ||
		errors.Is(execErr, relay.ErrWebhookEventStream) ||
		errors.Is(execErr, relay.ErrWebhookPrompt) ||
		errors.Is(execErr, relay.ErrWebhookAgentResponse) ||
		errors.Is(execErr, relay.ErrUnreachable) ||
		errors.Is(execErr, relay.ErrTimeout) {
		return failureModel
	}
	return failureBuild
}

var errRetryScheduled = errors.New("webhook: retry scheduled")
var errOpSkipped = errors.New("webhook: skipped by operator")
var errOpCancelled = errors.New("webhook: cancelled by operator")

func (s *Server) dispatcherFor(prKey string) *dispatcher {
	s.dispatchMu.Lock()
	defer s.dispatchMu.Unlock()
	return s.dispatchers["pr:"+strings.TrimSpace(prKey)]
}

// blockedQueueRow returns the queue row of a PR whose queue is blocked. The
// row carries the block reason and the kind that failed, so a surface can
// name the PR and the reason instead of a generic phrase.
func (s *Server) blockedQueueRow(ctx context.Context, prKey string) (*store.PRRun, error) {
	if s.prQueues == nil || strings.TrimSpace(prKey) == "" {
		return nil, nil
	}
	row, err := s.prQueues.Get(ctx, prKey)
	if err != nil || row == nil {
		return nil, err
	}
	if row.Status != store.PRStatusBlocked {
		return nil, nil
	}
	return row, nil
}

type retryWake int

const (
	wakeNone retryWake = iota
	wakeFire
	wakeSkip
	wakeCancel
	wakeShutdown
)

func (d *dispatcher) requestSkip() {
	d.cmdMu.Lock()
	d.skipRequested = true
	d.cmdMu.Unlock()
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

func (d *dispatcher) requestCancel() {
	d.cmdMu.Lock()
	d.cancelRequested = true
	d.cmdMu.Unlock()
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

func (d *dispatcher) requestRetryNow() {
	d.cmdMu.Lock()
	d.retryRequested = true
	d.cmdMu.Unlock()
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

func (d *dispatcher) isBackingOff() bool {
	d.cmdMu.Lock()
	defer d.cmdMu.Unlock()
	return d.backingOff
}

func (d *dispatcher) isActive() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.hasActive
}

func (d *dispatcher) takeIntent() retryWake {
	d.cmdMu.Lock()
	defer d.cmdMu.Unlock()
	switch {
	case d.cancelRequested:
		d.cancelRequested = false
		d.skipRequested = false
		d.retryRequested = false
		return wakeCancel
	case d.skipRequested:
		d.skipRequested = false
		d.retryRequested = false
		return wakeSkip
	case d.retryRequested:
		d.retryRequested = false
		return wakeFire
	default:
		return wakeNone
	}
}

func (d *dispatcher) sleepForRetry(prKey string, shutdownCtx context.Context) retryWake {
	d.cmdMu.Lock()
	d.backingOff = true
	d.cmdMu.Unlock()
	defer func() {
		d.cmdMu.Lock()
		d.backingOff = false
		d.cmdMu.Unlock()
	}()
	for {
		if op := d.takeIntent(); op != wakeNone {
			return op
		}
		var wait time.Duration
		if d.server.prQueues != nil {
			if row, err := d.server.prQueues.Get(context.Background(), prKey); err == nil && row != nil {
				wait = time.Until(time.Unix(row.NextRetryAt, 0))
			}
		}
		if wait <= 0 {
			return wakeFire
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-d.notify:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-shutdownCtx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return wakeShutdown
		case <-d.server.shutdownCtx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return wakeShutdown
		}
	}
}

func escalateReason(kind string, class failureClass, used, max int) string {
	return fmt.Sprintf("%s exhausted after %d/%d retries (%s) — operator action required", kind, used, max, class.label())
}

func (s *Server) escalateBlocked(ep config.EndpointConfig, prKey string, row *store.PRRun, class failureClass, used, max int) {
	s.escalateBlockedReason(ep, prKey, row, class, used, max, "", "")
}

func (s *Server) escalateBlockedReason(ep config.EndpointConfig, prKey string, row *store.PRRun, class failureClass, used, max int, reason, why string) {
	kind := runKind(row)
	notRetryable := reason == "" && max == 0
	what := fmt.Sprintf("%s run failed %d/%d times", kind, used, max)
	if reason == "" {
		if notRetryable {
			// Nothing was scheduled, so the reason names the class instead
			// of an exhaustion count.
			reason = notAutoRetryableReason(kind, class.label())
			what = kind + " run stopped on " + class.label()
		} else {
			reason = escalateReason(kind, class, used, max)
		}
	}
	if why == "" {
		why = class.label()
	}
	if !s.escalateBlock(ep, prKey, row, reason, what, why) {
		return
	}
	if notRetryable {
		slog.Error("webhook: PR blocked, failure not auto-retryable",
			"endpoint", ep.Name,
			"pr_key", prKey,
			"kind", kind,
			"class", class.label(),
		)
		return
	}
	slog.Error("webhook: PR blocked after retry exhaustion",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"kind", kind,
		"retries", fmt.Sprintf("%d/%d", used, max),
		"class", class.label(),
	)
}

// handOffNoChange blocks a PR whose run finished without changing anything.
// Asking again on the same head and review gets the same answer, so the
// operator gets the agent's own explanation instead of two more turns.
func (s *Server) handOffNoChange(ep config.EndpointConfig, prKey string, row *store.PRRun, workCtx *WebhookWorkContext) {
	kind := runKind(row)
	reply := ""
	if workCtx != nil {
		reply = replyExcerpt(workCtx.AgentReply, ep.Secret)
	}
	reason := kind + " made no change — operator action required"
	why := failureNoWork.label()
	if reply != "" {
		reason += ": " + reply
		why = reply
	}
	if !s.escalateBlock(ep, prKey, row, reason, kind+" run made no change", why) {
		return
	}
	slog.Warn("webhook: PR handed off, run made no change",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"kind", kind,
		"reply", reply,
	)
}

// handOffPermissionDenied blocks a PR whose run stopped on a permission the
// headless lane refused. The same prompt asks for the same scope again, so the
// operator gets the refused scope instead of more turns.
func (s *Server) handOffPermissionDenied(ep config.EndpointConfig, prKey string, row *store.PRRun, workCtx *WebhookWorkContext) {
	kind := runKind(row)
	scope := ""
	if workCtx != nil {
		scope = replyExcerpt(strings.Join(workCtx.Denied, "; "), ep.Secret)
	}
	reason := kind + " stopped on a denied permission — operator action required"
	why := failurePermission.label()
	if scope != "" {
		reason += ": " + scope
		why = scope
	}
	if !s.escalateBlock(ep, prKey, row, reason, kind+" run stopped on a denied permission", why) {
		return
	}
	slog.Warn("webhook: PR handed off, permission denied",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"kind", kind,
		"scope", scope,
	)
}

// handOffProviderLimit blocks a PR whose run stopped because the model
// provider will not answer before the run's deadline (quota or rate limit).
// Retrying cannot help until the operator restores the quota or switches the
// model, so the PR blocks at once with the provider's own message.
func (s *Server) handOffProviderLimit(ep config.EndpointConfig, prKey string, row *store.PRRun, execErr error) {
	kind := runKind(row)
	detail := ""
	if execErr != nil {
		if _, after, ok := strings.Cut(execErr.Error(), relay.ErrWebhookProviderLimit.Error()+": "); ok {
			detail = replyExcerpt(after, ep.Secret)
		}
	}
	reason := kind + " stopped on a provider limit — operator action required"
	why := failureProviderLimit.label()
	if detail != "" {
		reason += ": " + detail
		why = detail
	}
	if !s.escalateBlock(ep, prKey, row, reason, kind+" run stopped on a provider limit", why) {
		return
	}
	slog.Warn("webhook: PR handed off, provider limit",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"kind", kind,
		"detail", detail,
	)
}

// handOffWorkspace blocks a PR whose run could not get its worktree because
// the tree is dirty with changes occa did not make, or is attached to another
// execution. Waiting does not clean it, so the operator gets the path and the
// PR stays resumable with retry once the tree is fixed.
func (s *Server) handOffWorkspace(ep config.EndpointConfig, prKey string, row *store.PRRun, werr error) {
	kind := runKind(row)
	if kind == "run" {
		if lane := strings.TrimSpace(s.queueKind(ep.Name)); lane != "" {
			kind = lane
		}
	}
	detail := ""
	if werr != nil {
		detail = replyExcerpt(werr.Error(), ep.Secret)
	}
	reason := kind + " could not get its worktree — operator action required"
	why := "workspace not usable"
	if errors.Is(werr, ErrWorkspaceDiskFloor) {
		reason = kind + " could not create its workspace — disk below floor — operator action required"
		why = "disk below floor"
	}
	if detail != "" {
		reason += ": " + detail
		if why == "workspace not usable" {
			why = detail
		}
	}
	if !s.escalateBlockAt(ep, prKey, row, reason, kind+" run could not start", why, WorkspacePathOf(werr)) {
		return
	}
	slog.Warn("webhook: PR handed off, workspace not usable",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"kind", kind,
		"error", detail,
	)
}

func runKind(row *store.PRRun) string {
	if kind := strings.TrimSpace(row.ActiveKind); kind != "" {
		return kind
	}
	return "run"
}

const noChangeReplyRunes = 300

// replyExcerpt keeps the first paragraph of an agent reply, where the agent
// states its conclusion, bounded for a card line and a log attribute.
func replyExcerpt(text, secret string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	for _, paragraph := range strings.Split(text, "\n\n") {
		if secret != "" {
			paragraph = strings.ReplaceAll(paragraph, secret, "[redacted]")
		}
		paragraph = strings.Join(strings.Fields(paragraph), " ")
		if paragraph == "" {
			continue
		}
		if runes := []rune(paragraph); len(runes) > noChangeReplyRunes {
			paragraph = string(runes[:noChangeReplyRunes]) + "…"
		}
		return paragraph
	}
	return ""
}

// escalateBlock marks the PR blocked and tells the operator once per blocking
// episode. It reports whether this call started the episode.
func (s *Server) escalateBlock(ep config.EndpointConfig, prKey string, row *store.PRRun, reason, what, why string) bool {
	return s.escalateBlockAt(ep, prKey, row, reason, what, why, "")
}

// escalateBlockAt is escalateBlock for a reason about one worktree, whose
// path is kept on the blocked attempt.
func (s *Server) escalateBlockAt(ep config.EndpointConfig, prKey string, row *store.PRRun, reason, what, why, workspacePath string) bool {
	if row.Status == store.PRStatusBlocked {
		return false
	}
	if err := s.prQueues.SetBlocked(context.Background(), prKey, reason); err != nil {
		slog.Warn("webhook: block mark failed", "pr_key", prKey, "error", err)
		return false
	}
	s.stages.blockAt(context.Background(), prKey, blockedRunStage(row.ActiveKind, ep.Workflow), reason, workspacePath)
	if !s.markEscalated(prKey) {
		return false
	}
	// A new blocking episode freezes the parent again: the operator has to
	// act before the parent leaves the blocked phase.
	s.tasks.ClearReopen(prKey)
	threadID := strings.TrimSpace(row.ThreadID)
	repo, prNumber, _ := splitPRKey(prKey)
	if threadID == "" {
		if rec, ok := s.tasks.ResolvePRThread(prKey); ok {
			threadID = strings.TrimSpace(rec.ThreadID)
		}
	}
	ctx := context.Background()
	envelope := WebhookEnvelope{"repository": repo, "pr_number": prNumber}
	taskRepo, taskBranch := "", ""
	if rec, ok := s.tasks.ResolvePRThread(prKey); ok {
		if strings.TrimSpace(rec.Branch) != "" {
			envelope["head_branch"] = rec.Branch
		}
		taskRepo, taskBranch = rec.Repo, rec.Branch
	}
	// The record says blocked already: both cards are written from it, with
	// the lane beside the hold.
	s.repaintPRParent(ctx, ep, prKey, envelope)
	copyText := describeBlock(reason)
	if threadID != "" {
		view := s.surfaceLaneHeld(ctx, prKey, "")
		s.ensureThreadStatus(ctx, ep.Platform, ep.ChannelID, threadID, repo, "", prKey, ThreadStatusUpdate{
			Phase:  view.phase(),
			Lane:   view.lane,
			Action: copyText.statusAction(),
		})
		threadLine := formatBlockedCopy(repo, prNumber, copyText, s.statusIcons, false)
		target := threadTargetFor(ep.Platform, ep.ChannelID, threadID)
		if _, err := s.sendPhaseParent(ctx, ep.Platform, target, threadLine, blockedActionButtons(taskRepo, taskBranch, "", 1)); err != nil {
			slog.Warn("webhook: escalation thread line failed", "endpoint", ep.Name, "pr_key", prKey, "error", err)
		}
	}
	slog.Info("webhook: blocked notice", "pr_key", prKey, "what", what, "why", why)
	s.escalateToChannel(ctx, ep, formatBlockedCopy(repo, prNumber, copyText, s.statusIcons, true))
	return true
}

// planRetry classifies an executor failure for a PR run. It returns true when
// a backoff retry was persisted and the caller should re-execute; on retry
// exhaustion it escalates (blocked + mention) and returns false so the normal
// failure path records the terminal receipt. A run the watchdog already
// killed is never scheduled again: the live PR state is still resolved so a
// terminal PR is reported as refused. The live state is resolved for this
// decision only, so a later decision sees the PR as it is now.
func (s *Server) planRetry(ep config.EndpointConfig, prKey string, receiptID int64, execErr error, workCtx *WebhookWorkContext, timedOut, runDead bool) bool {
	if s.prQueues == nil || strings.TrimSpace(prKey) == "" {
		return false
	}
	if s.shutdownCtx != nil {
		select {
		case <-s.shutdownCtx.Done():
			return false
		default:
		}
	}
	class := classifyFailure(execErr, workCtx, s.stallFreshness, timedOut)
	max, backoffs := s.retryPolicyFor(class)
	ctx := context.Background()
	row, err := s.prQueues.Get(ctx, prKey)
	if err != nil || row == nil {
		return false
	}
	state, stateErr := s.newPRStateDecision(prKey).resolve(ctx)
	switch {
	case stateErr != nil || state == "":
		slog.Error("webhook: retry refused, PR state unresolvable",
			"endpoint", ep.Name,
			"pr_key", prKey,
			"error", stateErr,
		)
		if runDead {
			return false
		}
		s.escalateBlockedReason(ep, prKey, row, class, row.RetryCount, max,
			"live PR state unresolvable — retry refused (fail-closed)", "live PR state unknown")
		return false
	case state == PRStateMerged || state == PRStateClosed:
		s.refuseRetryForTerminalPR(ep, prKey, receiptID, state)
		return false
	}
	if runDead {
		slog.Error("webhook: retry not scheduled, run aborted by watchdog",
			"endpoint", ep.Name,
			"pr_key", prKey,
			"pr_state", state,
		)
		return false
	}
	if class == failurePermission {
		s.handOffPermissionDenied(ep, prKey, row, workCtx)
		return false
	}
	if class == failureProviderLimit {
		s.handOffProviderLimit(ep, prKey, row, execErr)
		return false
	}
	if row.RetryCount >= max {
		if class == failureNoWork {
			s.handOffNoChange(ep, prKey, row, workCtx)
			return false
		}
		s.escalateBlocked(ep, prKey, row, class, row.RetryCount, max)
		return false
	}
	wait := backoffs[0]
	if row.RetryCount < len(backoffs) {
		wait = backoffs[row.RetryCount]
	}
	fireAt := time.Now().Add(wait).Unix()
	if err := s.prQueues.SetRetryState(ctx, prKey, row.RetryCount+1, fireAt); err != nil {
		slog.Warn("webhook: retry persist failed", "endpoint", ep.Name, "pr_key", prKey, "error", err)
		return false
	}
	if err := s.deliveries.BumpAttempt(ctx, receiptID); err != nil {
		slog.Warn("webhook: retry bump failed", "endpoint", ep.Name, "pr_key", prKey, "error", err)
	}
	if class == failureReviewNotPosted && workCtx != nil && !workCtx.SessionAborted {
		s.keepReviewResume(receiptID, workCtx.SessionID)
	}
	s.reopenPRSurface(prKey)
	slog.Info("webhook: retry scheduled",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"class", class.label(),
		"retry", fmt.Sprintf("%d/%d", row.RetryCount+1, max),
		"backoff", wait.String(),
	)
	return true
}

// retryStillAllowed re-resolves the live PR state before a retry attempt
// starts: the PR may have reached a terminal state while the attempt waited
// for its backoff. An unresolvable state fails closed — the attempt is
// refused and the PR is escalated. A retry that cannot read the PR state may
// start a second agent turn on a merged PR, and that is the incident this
// guard exists to stop.
func (s *Server) retryStillAllowed(ep config.EndpointConfig, prKey string, receiptID int64) bool {
	state, err := s.newPRStateDecision(prKey).resolve(context.Background())
	if err != nil || state == "" {
		slog.Error("webhook: retry refused, PR state unresolvable",
			"endpoint", ep.Name,
			"pr_key", prKey,
			"error", err,
		)
		s.refuseRetryUnresolvableState(ep, prKey, receiptID)
		return false
	}
	if state == PRStateMerged || state == PRStateClosed {
		s.refuseRetryForTerminalPR(ep, prKey, receiptID, state)
		return false
	}
	return true
}

// refuseRetryUnresolvableState fails closed: the attempt is skipped and the
// PR is escalated, so an unreadable PR state never starts a second agent turn.
func (s *Server) refuseRetryUnresolvableState(ep config.EndpointConfig, prKey string, receiptID int64) {
	if s.prQueues != nil {
		if row, err := s.prQueues.Get(context.Background(), prKey); err == nil && row != nil {
			max, _ := s.retryPolicyFor(failureModel)
			s.escalateBlockedReason(ep, prKey, row, failureModel, row.RetryCount, max,
				"live PR state unresolvable — retry refused (fail-closed)", "live PR state unknown")
		}
	}
	s.skipDeliveryQuiet(ep, receiptID, "PR state unresolvable — retry refused (fail-closed)")
}

// refuseRetryForTerminalPR stops a retry whose PR already reached a terminal
// state: the delivery is skipped and the queue is drained, so no second run
// can write to a merged or closed PR.
func (s *Server) refuseRetryForTerminalPR(ep config.EndpointConfig, prKey string, receiptID int64, state string) {
	slog.Error("webhook: retry refused, PR terminal",
		"endpoint", ep.Name,
		"pr_key", prKey,
		"pr_state", state,
	)
	if d := s.dispatcherFor(prKey); d != nil {
		s.drainPRQueue(d, prKey, store.StageStateSkipped, "PR already "+state)
	}
	s.skipDeliveryQuiet(ep, receiptID, "PR already "+state)
}

func (s *Server) skipDeliveryQuiet(ep config.EndpointConfig, id int64, reason string) {
	if id == 0 {
		return
	}
	ok, err := s.deliveries.Transition(context.Background(), id, []store.WebhookStatus{store.WebhookStatusProcessing}, store.WebhookStatusSkipped, reason)
	if err != nil {
		slog.Error("webhook: skip transition failed", "endpoint", ep.Name, "delivery_id", id, "error", err)
		return
	}
	if !ok {
		slog.Info("webhook: skip transition skipped, delivery not processing", "endpoint", ep.Name, "delivery_id", id)
	}
}

// RecoverPRQueue reconciles persisted PR-queue state after a restart without
// re-executing anything: queued-but-unexecuted items cannot run because the
// delivery bodies live only in memory, so they are dropped with a count.
// Active rows become drained with a resume marker so /retry can rebuild them
// from live PR state instead of dead-ending on an empty active kind.
func (s *Server) RecoverPRQueue() string {
	if s.prQueues == nil {
		return "pr queue recovery skipped (no store)"
	}
	ctx := context.Background()
	runs, err := s.prQueues.ListUnresolved(ctx)
	if err != nil {
		slog.Error("webhook: pr queue recovery list failed", "error", err)
		return "pr queue recovery failed: " + err.Error()
	}
	var active, failed, dropped, blocked, resumed int
	for i := range runs {
		run := &runs[i]
		if run.Status == store.PRStatusBlocked {
			blocked++
			continue
		}
		active++
		droppedHere := 0
		if n, err := s.prQueues.ClearQueue(ctx, run.PRKey); err != nil {
			slog.Warn("webhook: pr queue recovery clear failed", "pr_key", run.PRKey, "error", err)
		} else {
			droppedHere = n
			dropped += n
		}
		kind := s.inferRetryKind(ctx, run)
		if run.ActiveDelivery != 0 {
			if rec, rerr := s.deliveries.GetByID(ctx, run.ActiveDelivery); rerr == nil && rec != nil && rec.Status == store.WebhookStatusProcessing {
				if _, terr := s.deliveries.Transition(ctx, rec.ID, []store.WebhookStatus{store.WebhookStatusProcessing}, store.WebhookStatusFailed, interruptedByRestart); terr == nil {
					failed++
				}
			}
		}
		if serr := s.prQueues.SetResumePending(ctx, run.PRKey, kind, run.ActiveDelivery); serr != nil {
			slog.Warn("webhook: pr queue recovery resume mark failed", "pr_key", run.PRKey, "error", serr)
			continue
		}
		resumed++
		slog.Info("webhook: pr recovery resume pending",
			"pr_key", run.PRKey,
			"kind", kind,
			"delivery_id", run.ActiveDelivery,
			"dropped", droppedHere,
		)
	}
	result := fmt.Sprintf("recovered %d active (resumed %d, failed %d), dropped %d queued, blocked %d", active, resumed, failed, dropped, blocked)
	slog.Warn("webhook: pr queue recovery", "result", result)
	return result
}
