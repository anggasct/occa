package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/relay"
	"github.com/anggasct/occa/internal/store"
)

func hasResolvablePR(envelope WebhookEnvelope) bool {
	if strings.TrimSpace(stringValue(envelope["pr_number"])) != "" {
		return true
	}
	if prs, ok := envelope["pr_numbers"].([]string); ok {
		for _, pr := range prs {
			if strings.TrimSpace(pr) != "" {
				return true
			}
		}
	}
	headBranch := strings.TrimSpace(stringValue(envelope["head_branch"]))
	defaultBranch := strings.TrimSpace(stringValue(envelope["default_branch"]))
	if headBranch != "" && (defaultBranch == "" || headBranch != defaultBranch) {
		return true
	}
	return false
}

// prState returns the terminal state of the referenced PR, if known: "open",
// "closed", or "merged". GitHub reports issue.state "closed" for both closed
// and merged PRs; the merged flag disambiguates (normalize already folds that
// into pr_state).
func prState(envelope WebhookEnvelope) string {
	return strings.ToLower(stringValue(envelope["pr_state"]))
}

func mergeProof(envelope WebhookEnvelope) bool {
	return boolValue(envelope["merged"]) || prState(envelope) == "merged"
}

func withMergeProof(envelope WebhookEnvelope) WebhookEnvelope {
	out := make(WebhookEnvelope, len(envelope)+2)
	for key, value := range envelope {
		out[key] = value
	}
	out["merged"] = true
	out["pr_state"] = "merged"
	return out
}

func mergeContradiction(envelope WebhookEnvelope) (string, bool) {
	if prState(envelope) == "open" {
		return "pr_state=open", true
	}
	eventType := strings.ToLower(strings.TrimSpace(stringValue(envelope["event_type"])))
	action := strings.ToLower(strings.TrimSpace(stringValue(envelope["action"])))
	if eventType == "pull_request" && !boolValue(envelope["merged"]) {
		switch action {
		case "opened", "reopened", "synchronize":
			return "pull_request." + action, true
		}
	}
	return "", false
}

func isSkippedStatus(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SKIP", "SKIPPED":
		return true
	}
	return false
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func formatAuditSummary(envelope WebhookEnvelope, workflow string, statusAndReason ...string) string {
	status, reason := "SKIP", ""
	if len(statusAndReason) == 1 {
		reason = statusAndReason[0]
	} else if len(statusAndReason) >= 2 {
		status, reason = statusAndReason[0], statusAndReason[1]
	}
	if workflow == "" {
		workflow = "webhook"
	}
	repository := auditField(stringValue(envelope["repository"]))
	if repository == "" {
		repository = "—"
	}
	pr := "PR: —"
	if number := auditField(stringValue(envelope["pr_number"])); number != "" {
		pr = "PR: #" + number
		if title := auditField(stringValue(envelope["title"])); title != "" {
			pr += " — " + clipRunes(title, 120)
		}
	}
	event := auditField(stringValue(envelope["event_type"]))
	if action := auditField(stringValue(envelope["action"])); action != "" {
		event += "." + action
	}
	if event == "" {
		event = "unknown"
	}

	lines := []string{
		"📨 GitHub Webhook · " + workflow,
		"Repo: " + repository,
		pr,
		"Event: " + event,
	}
	if head, base := auditField(stringValue(envelope["head_branch"])), auditField(stringValue(envelope["base_branch"])); head != "" || base != "" {
		lines = append(lines, "Branch: "+head+" → "+base)
	}
	if verdict := reviewVerdictLine(envelope); verdict != "" {
		lines = append(lines, verdict)
	}
	if model := auditField(stringValue(envelope["model"])); model != "" {
		lines = append(lines, "Model: "+model)
		if src := auditField(stringValue(envelope["model_source"])); src != "" {
			lines = append(lines, "Model source: "+src)
		}
	}
	lines = append(lines, "Status: "+status)
	if reason != "" {
		lines = append(lines, "Reason: "+clipRunes(auditField(reason), maxErrorSummaryRunes))
	}
	delivery := auditField(stringValue(envelope["delivery_id"]))
	if delivery == "" {
		delivery = "—"
	}
	lines = append(lines, "Delivery: "+delivery)
	return strings.Join(lines, "\n")
}

func auditTargetChannel(platform, channelID, threadID string) string {
	if platform == "telegram" && threadID != "" && !strings.Contains(channelID, ":") {
		return channelID + ":" + threadID
	}
	return channelID
}

func terminalRootCard(envelope WebhookEnvelope, workflow, status, reason, threadID, platform string, elapsed time.Duration) string {
	statusText := status
	switch status {
	case "COMPLETED":
		if elapsed > 0 {
			statusText = fmt.Sprintf("✅ COMPLETED (%s)", formatDuration(elapsed))
		} else {
			statusText = "✅ COMPLETED"
		}
	case "FAILED":
		if elapsed > 0 {
			statusText = fmt.Sprintf("⚠️ FAILED (%s)", formatDuration(elapsed))
		} else {
			statusText = "⚠️ FAILED"
		}
	}
	return FormatRootCard(envelope, workflow, statusText, reason, threadID, platform)
}

func FormatThreadName(envelope WebhookEnvelope, workflow string) string {
	workflow = strings.TrimSpace(workflow)
	if workflow == "" {
		workflow = "webhook"
	}
	pr := auditField(stringValue(envelope["pr_number"]))
	branch := auditField(stringValue(envelope["head_branch"]))
	if pr != "" && branch != "" {
		return clipRunes(fmt.Sprintf("PR #%s: %s (%s)", pr, workflow, branch), 100)
	}
	if pr != "" {
		return clipRunes(fmt.Sprintf("PR #%s: %s", pr, workflow), 100)
	}
	if branch != "" {
		return clipRunes(fmt.Sprintf("%s: %s", workflow, branch), 100)
	}
	delivery := auditField(stringValue(envelope["delivery_id"]))
	if len(delivery) > 8 {
		delivery = delivery[:8]
	}
	if delivery != "" && delivery != "—" {
		return clipRunes(fmt.Sprintf("%s (%s)", workflow, delivery), 100)
	}
	return clipRunes(workflow, 100)
}

func FormatRootCard(envelope WebhookEnvelope, workflow, status, reason, threadID, platform string) string {
	card := formatAuditSummary(envelope, workflow, status, reason)
	if threadID != "" && platform == "discord" {
		card += "\n➡️ Details in thread: <#" + threadID + ">"
	}
	return stripRootOnlyFields(card, envelope)
}

func stripRootOnlyFields(text string, envelope WebhookEnvelope) string {
	lines := strings.Split(text, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "Delivery:") || strings.HasPrefix(trimmed, "Event:") {
			continue
		}
		kept = append(kept, line)
	}
	text = strings.Join(kept, "\n")
	if delivery := strings.TrimSpace(stringValue(envelope["delivery_id"])); delivery != "" {
		text = strings.ReplaceAll(text, delivery, "")
	}
	return text
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Second)
	m := int(d / time.Minute)
	s := int((d % time.Minute) / time.Second)
	if m > 0 {
		return fmt.Sprintf("%dm %ds", m, s)
	}
	return fmt.Sprintf("%ds", s)
}

func auditField(value string) string {
	value = strings.Join(strings.Fields(value), " ")
	return strings.ReplaceAll(value, "<no value>", "")
}

func reviewVerdictLine(envelope WebhookEnvelope) string {
	verdict := strings.ToUpper(strings.TrimSpace(stringValue(envelope["review_verdict"])))
	if verdict == "" {
		return ""
	}
	line := "Review verdict: " + verdict
	if commit := strings.TrimSpace(stringValue(envelope["review_commit"])); commit != "" {
		if len(commit) > 7 {
			commit = commit[:7]
		}
		line += " · commit " + commit
	}
	if url := auditField(stringValue(envelope["review_url"])); url != "" {
		line += " · " + url
	}
	return line
}

func redactAuditSummary(summary, secret string) string {
	if secret == "" {
		return summary
	}
	return strings.ReplaceAll(summary, secret, "[redacted]")
}

func (s *Server) markSkipped(id int64, ep config.EndpointConfig, envelope WebhookEnvelope, reason string) {
	summary := redactAuditSummary(formatAuditSummary(envelope, ep.Workflow, "SKIP", reason), ep.Secret)
	s.stages.finish(context.Background(), ep.Name, stringValue(envelope["delivery_id"]), store.StageStateSkipped, redactAuditSummary(reason, ep.Secret))
	if id != 0 {
		ok, err := s.deliveries.Transition(context.Background(), id, []store.WebhookStatus{store.WebhookStatusProcessing}, store.WebhookStatusSkipped, summary)
		if err != nil {
			slog.Error("webhook: skip transition failed", "endpoint", ep.Name, "delivery_id", stringValue(envelope["delivery_id"]), "error", err)
			return
		}
		if !ok {
			slog.Warn("webhook: skip transition lost race", "endpoint", ep.Name, "delivery_id", stringValue(envelope["delivery_id"]))
			return
		}
	}
}

func FormatProgressStatus(step int, tool, toolCtx string, elapsed time.Duration) string {
	now := time.Now()
	return relay.FormatWorkingText(relay.WorkingTextParams{
		Step:        step,
		Tool:        tool,
		ToolContext: toolCtx,
		ToolCount:   1,
		ToolStart:   now.Add(-elapsed),
		Now:         now,
	})
}

func (s *Server) emitAudit(ctx context.Context, ep config.EndpointConfig, envelope WebhookEnvelope, status, reason, card string, workCtx ...*WebhookWorkContext) {
	var wCtx *WebhookWorkContext
	if len(workCtx) > 0 {
		wCtx = workCtx[0]
	}

	threadID := ""
	rootID := ""
	prKey := ""
	if wCtx != nil {
		threadID = wCtx.ThreadID
		rootID = wCtx.RootMessageID
		prKey = strings.TrimSpace(wCtx.PRKey)
	}
	if (threadID == "" || rootID == "") && s.tasks != nil {
		if repo, branch := TaskRepoBranch(WebhookExecutionKey{}, envelope); repo != "" && branch != "" {
			if _, _, rec, ok := s.tasks.ResolveForDelivery(WebhookExecutionKey{}, envelope, "audit"); ok {
				if threadID == "" && rec.ThreadID != "" {
					threadID = rec.ThreadID
				}
				if rootID == "" && rec.RootMessageID != "" {
					rootID = rec.RootMessageID
				}
			}
		}
	}
	if prKey == "" {
		prKey = s.prKeyForEnvelope(ep, envelope)
	}
	if prKey != "" {
		outcomePosted := wCtx != nil && wCtx.OutcomePosted
		s.emitPRAudit(ctx, ep, envelope, status, reason, prKey, threadID, outcomePosted)
		return
	}
	if threadID != "" {
		outcomePosted := wCtx != nil && wCtx.OutcomePosted
		s.postThreadDetail(ctx, ep, threadID, envelope, status, reason, outcomePosted)
		return
	}

	if status == "SKIP" && !ep.NotifyOnSkip() {
		return
	}

	targetChannel := auditTargetChannel(ep.Platform, ep.ChannelID, "")
	repo, branch := TaskRepoBranch(WebhookExecutionKey{}, envelope)
	buttons := TaskParentButtons(ep.Platform, s.guildIDFor(ep.Platform, ep.ChannelID, ""), envelope, repo, branch, "")
	text := card
	if text == "" {
		elapsed := time.Duration(0)
		if wCtx != nil && !wCtx.StartTime.IsZero() {
			elapsed = time.Since(wCtx.StartTime)
		}
		text = terminalRootCard(envelope, ep.Workflow, status, reason, "", ep.Platform, elapsed)
	}
	text = WithTaskHeaderWithButtons(text, envelope, ep.Workflow, TaskStatusForAudit(status, ep.Workflow), s.statusIcons, ep.Platform, buttons)
	text = redactAuditSummary(text, ep.Secret)

	if rootID != "" && (s.editor != nil || s.editorButtons != nil) {
		if err := s.editParent(ctx, ep.Platform, targetChannel, rootID, text, buttons); err == nil {
			return
		} else {
			slog.Warn("webhook: failed to edit root card, posting it once", "endpoint", ep.Name, "error", err)
		}
	}
	if s.notifier == nil && s.sender == nil && s.senderButtons == nil {
		slog.Info("webhook: audit notification skipped", "endpoint", ep.Name, "status", status)
		return
	}
	id, err := s.sendParent(ctx, ep.Platform, targetChannel, text, buttons)
	if err != nil {
		slog.Warn("webhook: audit notification failed", "endpoint", ep.Name, "status", status, "error", err)
		return
	}
	if id != "" && repo != "" && branch != "" && s.tasks != nil {
		s.tasks.Upsert(repo, branch, id, "", TaskStatusForAudit(status, ep.Workflow))
	}
}

func (s *Server) postThreadDetail(ctx context.Context, ep config.EndpointConfig, threadID string, envelope WebhookEnvelope, status, reason string, outcomePosted bool) {
	if threadID == "" {
		return
	}
	repo, branch := TaskRepoBranch(WebhookExecutionKey{}, envelope)
	taskStatus := TaskStatusForAudit(status, ep.Workflow)
	envelope = s.gateEnvelope(ep, envelope)
	var target string
	if ep.Platform == "telegram" && !strings.Contains(ep.ChannelID, ":") {
		target = ep.ChannelID + ":" + threadID
	} else if ep.Platform == "discord" {
		target = threadID
	} else {
		target = auditTargetChannel(ep.Platform, ep.ChannelID, threadID)
	}
	if repo != "" && branch != "" {
		s.postPhaseBannerIfChanged(ctx, ep.Platform, ep.ChannelID, threadID, repo, branch, ep.Workflow, reason)
		phase := PhaseForWorkflow(ep.Workflow)
		s.ensureThreadStatus(ctx, ep.Platform, ep.ChannelID, threadID, repo, branch, "", ThreadStatusUpdate{
			Phase:   phase,
			Waiting: waitingReasonForGate(envelope),
			Next:    NextStepForPhase(phase),
		})
	}
	if outcomePosted {
		return
	}
	slim := redactAuditSummary(FormatThreadSlimCard(envelope, ep.Workflow, taskStatus, s.statusIcons), ep.Secret)
	if strings.TrimSpace(slim) == "" {
		return
	}
	if err := s.notifyThread(ctx, ep.Platform, target, slim); err != nil {
		slog.Warn("webhook: thread detail post failed", "endpoint", ep.Name, "status", status, "error", err)
	}
}

// timeoutSummary renders the timeout-path failure summary: the canned budget
// line plus the observed-turn classification (stall before first token, stall
// mid-turn, or long generation), so a FAILED notification names the cause.
func timeoutSummary(budget, stallFreshness time.Duration, workCtx *WebhookWorkContext) string {
	summary := "timed out after " + budget.String()
	if workCtx == nil {
		return summary
	}
	model := ""
	if workCtx.Model != nil {
		model = workCtx.Model.String()
	}
	return summary + " — " + relay.ClassifyTimeoutFailure(workCtx.Progress, budget, model, stallFreshness)
}

// emitPRAudit writes the PR surfaces: the channel parent stays one line, the
// thread carries the state line and a single run outcome message.
func (s *Server) emitPRAudit(ctx context.Context, ep config.EndpointConfig, envelope WebhookEnvelope, status, reason, prKey, threadID string, outcomePosted bool) {
	skip := isSkippedStatus(status)
	lane := s.registryLane(prKey)
	if !skip && (lane == "" || lane == PhaseQueued) && admissionPhase(ep.Workflow) != "" {
		lane = PhaseForWorkflow(ep.Workflow)
	}
	// How the run ended is the record's to show: a run that failed holds its
	// lane as failed, or as blocked once the PR is blocked.
	view := s.surfaceLaneHeld(ctx, prKey, lane)
	phase := view.phase()
	if phase == "" {
		return
	}
	if !skip {
		s.syncPhaseParent(ctx, ep, prKey, envelope, view.lane)
	}
	if strings.TrimSpace(threadID) == "" {
		return
	}
	envelope = withGateVerdict(envelope, s.gateVerdict(prKey))
	taskRepo, branch := TaskRepoBranch(WebhookExecutionKey{}, envelope)
	if !skip {
		s.postPhaseBannerIfChanged(ctx, ep.Platform, ep.ChannelID, threadID, taskRepo, branch, ep.Workflow, reason)
	}
	waiting, action := s.queueState(ctx, prKey, phase)
	if action == "" {
		if gateReason := waitingReasonForGate(envelope); gateReason != "" {
			waiting = gateReason
		}
	}
	s.ensureThreadStatus(ctx, ep.Platform, ep.ChannelID, threadID, taskRepo, branch, prKey, ThreadStatusUpdate{
		Phase:   phase,
		Lane:    view.lane,
		Waiting: waiting,
		Next:    NextStepForPhase(phase),
		Action:  action,
	})
	if outcomePosted {
		return
	}
	outcome := redactAuditSummary(FormatRunOutcome(envelope, ep.Workflow, status, reason, NextStepForPhase(phase)), ep.Secret)
	if strings.TrimSpace(outcome) == "" {
		return
	}
	target := threadTargetFor(ep.Platform, ep.ChannelID, threadID)
	if err := s.notifyThread(ctx, ep.Platform, target, outcome); err != nil {
		slog.Warn("webhook: run outcome post failed", "endpoint", ep.Name, "pr_key", prKey, "error", err)
	}
}
