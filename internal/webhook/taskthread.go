package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/anggasct/occa/internal/channel"
	"github.com/anggasct/occa/internal/config"
	"github.com/anggasct/occa/internal/skills"
	"github.com/anggasct/occa/internal/store"
)

type TaskStatus string

const (
	TaskDispatched TaskStatus = "dispatched"
	TaskClaimed    TaskStatus = "claimed"
	TaskPROpened   TaskStatus = "pr_opened"
	TaskMerged     TaskStatus = "merged"
	TaskEvent      TaskStatus = "event"
	TaskFailed     TaskStatus = "failed"
)

var DefaultTaskStatusIcons = map[string]string{
	"dispatched": "⏳",
	"claimed":    "👀",
	"pr_opened":  "🔨",
	"merged":     "✅",
	"event":      "📨",
	"failed":     "❌",
}

var DefaultTaskStatusColors = map[string]int{
	"dispatched": 0x3498DB,
	"claimed":    0x3498DB,
	"pr_opened":  0x2ECC71,
	"merged":     0x9B59B6,
	"event":      0x95A5A6,
	"failed":     0xE74C3C,
}

var RequiredTaskWorkflows = []string{"review", "fix", "merge", "merged"}

func StatusForWorkflow(workflow string) TaskStatus {
	switch strings.TrimSpace(strings.ToLower(workflow)) {
	case "review":
		return TaskClaimed
	case "fix", "merge":
		return TaskPROpened
	case "merged":
		return TaskMerged
	case "custom":
		return TaskEvent
	default:
		return TaskDispatched
	}
}

func TaskStatusForAudit(auditStatus, workflow string) TaskStatus {
	if strings.EqualFold(strings.TrimSpace(auditStatus), "FAILED") {
		return TaskFailed
	}
	return StatusForWorkflow(workflow)
}

func isTaskTerminal(status TaskStatus) bool {
	switch status {
	case TaskMerged, TaskFailed:
		return true
	}
	return false
}

func lookupStatusOverride(keys []string, want TaskStatus) string {
	for _, k := range keys {
		if strings.EqualFold(strings.TrimSpace(k), string(want)) {
			return k
		}
	}
	return ""
}

func TaskIcon(status TaskStatus, overrides map[string]string) string {
	if key := lookupStatusOverride(statusOverrideKeys(overrides), status); key != "" {
		if icon := strings.TrimSpace(overrides[key]); icon != "" {
			return icon
		}
	}
	if icon := DefaultTaskStatusIcons[string(status)]; icon != "" {
		return icon
	}
	return DefaultTaskStatusIcons["event"]
}

func TaskColor(status TaskStatus, overrides map[string]int) int {
	if key := lookupStatusOverride(statusColorKeys(overrides), status); key != "" {
		if color, ok := overrides[key]; ok && color >= 0 && color <= 0xFFFFFF {
			return color
		}
	}
	if color, ok := DefaultTaskStatusColors[string(status)]; ok {
		return color
	}
	return DefaultTaskStatusColors["event"]
}

func statusOverrideKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func statusColorKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func normalizeRepoKey(repo string) string {
	s := strings.TrimSpace(repo)
	if s == "" {
		return ""
	}
	if canonical, err := config.CanonicalRepository(s); err == nil {
		return config.RepositoryPath(canonical)
	}
	lower := strings.ToLower(s)
	lower = strings.TrimSuffix(lower, ".git")
	lower = strings.Trim(lower, "/")
	if rest, ok := strings.CutPrefix(lower, "github.com/"); ok {
		return rest
	}
	return lower
}

func normalizeBranchKey(branch string) string {
	return strings.ToLower(strings.TrimSpace(branch))
}

func TaskThreadKey(repo, branch string) string {
	return normalizeRepoKey(repo) + "#" + normalizeBranchKey(branch)
}

func TaskRepoBranch(key WebhookExecutionKey, envelope WebhookEnvelope) (string, string) {
	repo := strings.TrimSpace(key.Repository)
	branch := strings.TrimSpace(key.Branch)
	if repo == "" {
		repo = strings.TrimSpace(stringValue(envelope["repository"]))
	}
	if branch == "" {
		branch = strings.TrimSpace(stringValue(envelope["head_branch"]))
	}
	return normalizeRepoKey(repo), normalizeBranchKey(branch)
}

type TaskThreadRecord struct {
	Repo            string
	Branch          string
	RootMessageID   string
	ThreadID        string
	Status          TaskStatus
	Color           int
	UpdatedAt       time.Time
	SpecPath        string
	StatusMessageID string
	Phase           string
	SurfacePhase    string
	PRNumber        string
}

// SurfaceUpdate carries the state of a PR channel parent.
type SurfaceUpdate struct {
	RootMessageID string
	Repo          string
	PRNumber      string
	PRURL         string
	Branch        string
	ThreadID      string
	// Phase is the lane the parent shows. Held is why the record holds it
	// (blocked or failed), empty while the lane moves.
	Phase           string
	Held            string
	StatusMessageID string
	Reopened        bool
	LastWriteAt     time.Time
}

// SurfaceGate holds the approval and CI state a delivery reported for a PR.
// The merge gate reads it to decide whether the merge button may be pressed.
type SurfaceGate struct {
	Approval string
	CI       string
	// Commit is the commit the verdict was observed on. A verdict on
	// another commit does not clear a blocking one unless it is the head.
	Commit string
	// Head is the newest commit observed for the PR, from any delivery that
	// carried one. A blocking verdict on an older commit is stale once Head
	// has moved past it.
	Head string
	// ReviewID and ReviewAt order two verdicts on the same commit. GitHub
	// review ids increase with submission time; the timestamp is the
	// fallback when an id is unavailable.
	ReviewID int64
	ReviewAt int64
}

// Allows reports whether the approval and CI half of the merge gate passes.
// An unknown state is not a failure: the binary only knows what it has seen.
func (g SurfaceGate) Allows() bool {
	if approval := strings.TrimSpace(g.Approval); approval != "" && approval != "approved" {
		stale := false
		if commit := strings.TrimSpace(g.Commit); commit != "" {
			if head := strings.TrimSpace(g.Head); head != "" && head != commit {
				stale = true
			}
		}
		if !stale {
			return false
		}
	}
	switch strings.TrimSpace(g.CI) {
	case "success":
		return true
	case "pending", "failure":
		return false
	}
	return true
}

type TaskThreadRegistry struct {
	mu        sync.RWMutex
	records   map[string]TaskThreadRecord
	prThreads map[string]string
	surfaces  map[string]SurfaceUpdate
	gates     map[string]SurfaceGate
	icons     map[string]string
	colors    map[string]int
	// statusByThread holds the thread state line per thread. The state line
	// belongs to the thread, not to a (repo, branch, PR) key: the dispatch
	// writer and the PR-queue writer must edit the same message.
	statusByThread map[string]string
}

func NewTaskThreadRegistry() *TaskThreadRegistry {
	return &TaskThreadRegistry{
		records:        make(map[string]TaskThreadRecord),
		prThreads:      make(map[string]string),
		surfaces:       make(map[string]SurfaceUpdate),
		gates:          make(map[string]SurfaceGate),
		statusByThread: make(map[string]string),
	}
}

func (t *TaskThreadRegistry) SetStatusConfig(icons map[string]string, colors map[string]int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	normalizedIcons := make(map[string]string, len(icons))
	for k, v := range icons {
		normalizedIcons[strings.ToLower(strings.TrimSpace(k))] = v
	}
	normalizedColors := make(map[string]int, len(colors))
	for k, v := range colors {
		normalizedColors[strings.ToLower(strings.TrimSpace(k))] = v
	}
	t.icons = normalizedIcons
	t.colors = normalizedColors
}

func (t *TaskThreadRegistry) Lookup(repo, branch string) (TaskThreadRecord, bool) {
	if strings.TrimSpace(repo) == "" || strings.TrimSpace(branch) == "" {
		return TaskThreadRecord{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	rec, ok := t.records[TaskThreadKey(repo, branch)]
	return rec, ok
}

func (t *TaskThreadRegistry) ResolvePRThread(prKey string) (TaskThreadRecord, bool) {
	if strings.TrimSpace(prKey) == "" {
		return TaskThreadRecord{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	taskKey, ok := t.prThreads[strings.TrimSpace(prKey)]
	if !ok {
		return TaskThreadRecord{}, false
	}
	rec, ok := t.records[taskKey]
	return rec, ok
}

func (t *TaskThreadRegistry) LinkPRThread(prKey string, rec TaskThreadRecord) {
	if strings.TrimSpace(prKey) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.prThreads == nil {
		t.prThreads = make(map[string]string)
	}
	t.prThreads[strings.TrimSpace(prKey)] = TaskThreadKey(rec.Repo, rec.Branch)
}

// PRKeyForTask returns the PR key of the surface that owns a task record.
func (t *TaskThreadRegistry) PRKeyForTask(taskKey string) (string, bool) {
	taskKey = strings.TrimSpace(taskKey)
	if t == nil || taskKey == "" {
		return "", false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for prKey, key := range t.prThreads {
		if key == taskKey {
			return prKey, true
		}
	}
	return "", false
}

// ReopenSurface marks a PR surface as actionable again. The operator acted on
// a blocked PR, so the next phase change may edit the channel parent again.
func (t *TaskThreadRegistry) ReopenSurface(prKey string) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.surfaces == nil {
		t.surfaces = make(map[string]SurfaceUpdate)
	}
	key := strings.TrimSpace(prKey)
	surface := t.surfaces[key]
	surface.Reopened = true
	t.surfaces[key] = surface
}

// SurfaceReopened reports whether the operator acted on the PR since it was
// blocked.
func (t *TaskThreadRegistry) SurfaceReopened(prKey string) bool {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.surfaces[strings.TrimSpace(prKey)].Reopened
}

// ClearReopen forgets the operator action on a PR: a new blocking episode
// freezes the parent again.
func (t *TaskThreadRegistry) ClearReopen(prKey string) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.surfaces == nil {
		return
	}
	key := strings.TrimSpace(prKey)
	surface, ok := t.surfaces[key]
	if !ok {
		return
	}
	surface.Reopened = false
	t.surfaces[key] = surface
}

// SetGate records the approval and CI state a delivery reported for a PR.
func (t *TaskThreadRegistry) SetGate(prKey string, gate SurfaceGate) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.gates == nil {
		t.gates = make(map[string]SurfaceGate)
	}
	t.gates[strings.TrimSpace(prKey)] = gate
}

// Gate returns the approval and CI state known for a PR.
func (t *TaskThreadRegistry) Gate(prKey string) (SurfaceGate, bool) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return SurfaceGate{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	gate, ok := t.gates[strings.TrimSpace(prKey)]
	return gate, ok
}

// GateAllows reports whether the approval and CI half of the merge gate
// passes for a PR.
func (t *TaskThreadRegistry) GateAllows(prKey string) bool {
	gate, ok := t.Gate(prKey)
	if !ok {
		return true
	}
	return gate.Allows()
}

func (t *TaskThreadRegistry) PRKeyForThread(threadID string) (string, bool) {
	threadID = strings.TrimSpace(threadID)
	if t == nil || threadID == "" {
		return "", false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for prKey, taskKey := range t.prThreads {
		rec, ok := t.records[taskKey]
		if !ok {
			continue
		}
		if strings.TrimSpace(rec.ThreadID) == threadID {
			return prKey, true
		}
	}
	return "", false
}

func (t *TaskThreadRegistry) ResolveTaskThread(repo, branch, caller string) (TaskThreadRecord, bool) {
	canonical := TaskThreadKey(repo, branch)
	normRepo := normalizeRepoKey(repo)
	normBranch := normalizeBranchKey(branch)
	if t == nil {
		slog.Info("webhook: task thread resolve", "caller", caller, "canonical_key", canonical, "repo", normRepo, "branch", normBranch, "hit", false)
		return TaskThreadRecord{}, false
	}
	rec, ok := t.Lookup(repo, branch)
	if ok {
		slog.Info("webhook: task thread resolve", "caller", caller, "canonical_key", canonical, "repo", normRepo, "branch", normBranch, "hit", true, "thread_id", rec.ThreadID, "root_message_id", rec.RootMessageID, "status", string(rec.Status))
		return rec, true
	}
	tried, sameKey, sameThread, hasSame, triedExists := t.MissDetail(repo, branch)
	slog.Info("webhook: task thread resolve", "caller", caller, "canonical_key", canonical, "repo", normRepo, "branch", normBranch, "hit", false, "tried_key", tried, "same_branch_key", sameKey, "same_branch_thread", sameThread, "has_same_branch", hasSame, "tried_exists", triedExists)
	return TaskThreadRecord{}, false
}

func (t *TaskThreadRegistry) ResolveForDelivery(key WebhookExecutionKey, envelope WebhookEnvelope, caller string) (string, string, TaskThreadRecord, bool) {
	repo, branch := TaskRepoBranch(key, envelope)
	rec, ok := t.ResolveTaskThread(repo, branch, caller)
	return repo, branch, rec, ok
}

func TaskThreadKeyForDelivery(key WebhookExecutionKey, envelope WebhookEnvelope) string {
	repo, branch := TaskRepoBranch(key, envelope)
	return TaskThreadKey(repo, branch)
}

func (t *TaskThreadRegistry) Upsert(repo, branch, rootID, threadID string, status TaskStatus) TaskThreadRecord {
	return t.UpsertWithSpec(repo, branch, rootID, threadID, status, "")
}

func (t *TaskThreadRegistry) UpsertWithSpec(repo, branch, rootID, threadID string, status TaskStatus, specPath string) TaskThreadRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.records == nil {
		t.records = make(map[string]TaskThreadRecord)
	}
	key := TaskThreadKey(repo, branch)
	prev := t.records[key]
	if rootID == "" {
		rootID = prev.RootMessageID
	}
	if threadID == "" {
		if rootID == "" || rootID == prev.RootMessageID {
			threadID = prev.ThreadID
		}
	}
	specPath = strings.TrimSpace(specPath)
	if specPath == "" {
		specPath = strings.TrimSpace(prev.SpecPath)
	}
	rec := TaskThreadRecord{
		Repo:            normalizeRepoKey(repo),
		Branch:          normalizeBranchKey(branch),
		RootMessageID:   rootID,
		ThreadID:        threadID,
		Status:          status,
		Color:           TaskColor(status, t.colors),
		UpdatedAt:       time.Now(),
		SpecPath:        specPath,
		StatusMessageID: prev.StatusMessageID,
		Phase:           prev.Phase,
		SurfacePhase:    prev.SurfacePhase,
		PRNumber:        prev.PRNumber,
	}
	t.records[key] = rec
	return rec
}

func (t *TaskThreadRegistry) SetStatusMessage(repo, branch, msgID string) TaskThreadRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.records == nil {
		t.records = make(map[string]TaskThreadRecord)
	}
	key := TaskThreadKey(repo, branch)
	prev := t.records[key]
	prev.Repo = normalizeRepoKey(repo)
	prev.Branch = normalizeBranchKey(branch)
	prev.StatusMessageID = strings.TrimSpace(msgID)
	prev.UpdatedAt = time.Now()
	t.records[key] = prev
	return prev
}

func (t *TaskThreadRegistry) SetPhase(repo, branch, phase string) TaskThreadRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.records == nil {
		t.records = make(map[string]TaskThreadRecord)
	}
	key := TaskThreadKey(repo, branch)
	prev := t.records[key]
	prev.Repo = normalizeRepoKey(repo)
	prev.Branch = normalizeBranchKey(branch)
	prev.Phase = strings.TrimSpace(phase)
	prev.UpdatedAt = time.Now()
	t.records[key] = prev
	return prev
}

// SetSurface records the state of the channel parent for a PR. The parent is
// the index surface: one line, edited only when the phase changes.
func (t *TaskThreadRegistry) SetSurface(prKey string, update SurfaceUpdate) TaskThreadRecord {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return TaskThreadRecord{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.surfaces == nil {
		t.surfaces = make(map[string]SurfaceUpdate)
	}
	key := strings.TrimSpace(prKey)
	surface := t.surfaces[key]
	if id := strings.TrimSpace(update.RootMessageID); id != "" {
		surface.RootMessageID = id
	}
	if number := strings.TrimSpace(update.PRNumber); number != "" {
		surface.PRNumber = number
	}
	if url := strings.TrimSpace(update.PRURL); url != "" {
		surface.PRURL = url
	}
	if branch := strings.TrimSpace(update.Branch); branch != "" {
		surface.Branch = branch
	}
	if threadID := strings.TrimSpace(update.ThreadID); threadID != "" {
		surface.ThreadID = threadID
	}
	surface.Phase = strings.TrimSpace(update.Phase)
	surface.Held = strings.TrimSpace(update.Held)
	if update.LastWriteAt.IsZero() {
		surface.LastWriteAt = time.Now()
	} else {
		surface.LastWriteAt = update.LastWriteAt
	}
	t.surfaces[key] = surface

	if t.records == nil {
		t.records = make(map[string]TaskThreadRecord)
	}
	taskKey, ok := t.prThreads[key]
	if !ok {
		taskKey = TaskThreadKey(update.Repo, update.Branch)
		if t.prThreads == nil {
			t.prThreads = make(map[string]string)
		}
		t.prThreads[key] = taskKey
	}
	prev := t.records[taskKey]
	if strings.TrimSpace(update.Repo) != "" {
		prev.Repo = normalizeRepoKey(update.Repo)
	}
	if surface.PRNumber != "" {
		prev.PRNumber = surface.PRNumber
	}
	prev.SurfacePhase = surface.Phase
	if id := strings.TrimSpace(surface.RootMessageID); id != "" {
		switch {
		case strings.TrimSpace(prev.RootMessageID) == "":
			prev.RootMessageID = id
		case strings.TrimSpace(prev.RootMessageID) != id:
			slog.Info("webhook: task thread root preserved",
				"pr_key", key,
				"task_key", taskKey,
				"kept_root_message_id", prev.RootMessageID,
				"ignored_root_message_id", id,
			)
		}
	}
	if surface.ThreadID != "" {
		prev.ThreadID = surface.ThreadID
	}
	prev.UpdatedAt = time.Now()
	t.records[taskKey] = prev
	return prev
}

// SurfaceDetail returns the full state of a PR channel parent.
func (t *TaskThreadRegistry) SurfaceDetail(prKey string) (SurfaceUpdate, bool) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return SurfaceUpdate{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	surface, ok := t.surfaces[strings.TrimSpace(prKey)]
	if !ok {
		return SurfaceUpdate{}, false
	}
	return surface, true
}

// SetSurfaceStatusMessage records the id of the thread state line of a PR.
func (t *TaskThreadRegistry) SetSurfaceStatusMessage(prKey, msgID string) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.surfaces == nil {
		t.surfaces = make(map[string]SurfaceUpdate)
	}
	key := strings.TrimSpace(prKey)
	surface := t.surfaces[key]
	surface.StatusMessageID = strings.TrimSpace(msgID)
	t.surfaces[key] = surface
}

// SetStatusMessageForThread records the id of the thread state line of a
// thread. Every writer of a thread's state line edits this one message.
func (t *TaskThreadRegistry) SetStatusMessageForThread(threadID, msgID string) {
	if t == nil || strings.TrimSpace(threadID) == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.statusByThread == nil {
		t.statusByThread = make(map[string]string)
	}
	t.statusByThread[strings.TrimSpace(threadID)] = strings.TrimSpace(msgID)
}

// StatusMessageIDForThread returns the id of the thread state line of a
// thread.
func (t *TaskThreadRegistry) StatusMessageIDForThread(threadID string) string {
	if t == nil || strings.TrimSpace(threadID) == "" {
		return ""
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return strings.TrimSpace(t.statusByThread[strings.TrimSpace(threadID)])
}

// RecordStatusMessage records the id of a thread's state line in the thread
// map and in the (repo, branch, PR) map, so every writer of that line finds
// the same message.
func (t *TaskThreadRegistry) RecordStatusMessage(threadID, repo, branch, prKey, msgID string) {
	t.SetStatusMessageForThread(threadID, msgID)
	t.SetStatusMessageKeyed(repo, branch, prKey, msgID)
}

// SetStatusMessageKeyed records the id of the thread state line. PR surfaces
// are tracked per PR, the legacy task path per repo and branch.
func (t *TaskThreadRegistry) SetStatusMessageKeyed(repo, branch, prKey, msgID string) {
	if strings.TrimSpace(prKey) != "" {
		t.SetSurfaceStatusMessage(prKey, msgID)
		return
	}
	t.SetStatusMessage(repo, branch, msgID)
}

// SurfaceRootOwner returns the PR whose channel parent is a given message.
// A parent belongs to one PR: a second PR may not edit it.
func (t *TaskThreadRegistry) SurfaceRootOwner(rootID string) (string, bool) {
	if t == nil || strings.TrimSpace(rootID) == "" {
		return "", false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for prKey, surface := range t.surfaces {
		if strings.TrimSpace(surface.RootMessageID) == strings.TrimSpace(rootID) {
			return prKey, true
		}
	}
	return "", false
}

// SurfaceState returns the parent message id, the phase currently shown on
// the parent and the PR number of a PR surface.
func (t *TaskThreadRegistry) SurfaceState(prKey string) (string, Phase, string, bool) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return "", "", "", false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	surface, ok := t.surfaces[strings.TrimSpace(prKey)]
	if !ok {
		return "", "", "", false
	}
	lane, held := surfaceLaneOf(surface)
	return strings.TrimSpace(surface.RootMessageID), effectivePhase(lane, held), strings.TrimSpace(surface.PRNumber), true
}

// SurfaceLane returns the lane a PR's parent shows and the hold beside it. A
// surface that stores blocked or failed as its phase is one of the old
// writes: it reads as that hold with no lane.
func (t *TaskThreadRegistry) SurfaceLane(prKey string) (Phase, Phase) {
	if t == nil || strings.TrimSpace(prKey) == "" {
		return "", ""
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	lane, held := surfaceLaneOf(t.surfaces[strings.TrimSpace(prKey)])
	return lane, held
}

func surfaceLaneOf(surface SurfaceUpdate) (Phase, Phase) {
	lane, _ := ParsePhase(surface.Phase)
	held, _ := ParsePhase(surface.Held)
	if isHeld(lane) {
		lane, held = "", lane
	}
	if lane == PhaseMerged {
		held = ""
	}
	return lane, held
}

func effectivePhase(lane, held Phase) Phase {
	if held != "" {
		return held
	}
	return lane
}

func (t *TaskThreadRegistry) Snapshot() map[string]TaskThreadRecord {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make(map[string]TaskThreadRecord, len(t.records))
	for k, v := range t.records {
		out[k] = v
	}
	return out
}

func (t *TaskThreadRegistry) MissDetail(repo, branch string) (string, string, string, bool, bool) {
	tried := TaskThreadKey(repo, branch)
	wantBranch := normalizeBranchKey(branch)
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, triedExists := t.records[tried]
	if wantBranch == "" {
		return tried, "", "", false, triedExists
	}
	fallbackKey := ""
	for key, rec := range t.records {
		if key == tried {
			continue
		}
		_, keyBranch, ok := strings.Cut(key, "#")
		if !ok || keyBranch != wantBranch {
			continue
		}
		if strings.TrimSpace(rec.ThreadID) != "" {
			return tried, key, rec.ThreadID, true, triedExists
		}
		if fallbackKey == "" {
			fallbackKey = key
		}
	}
	if fallbackKey != "" {
		return tried, fallbackKey, "", true, triedExists
	}
	return tried, "", "", false, triedExists
}

func FormatTaskParent(repo, branch, prNumber string, status TaskStatus, icons map[string]string) string {
	icon := TaskIcon(status, icons)
	label := string(status)
	head := strings.TrimSpace(repo) + "#" + strings.TrimSpace(branch)
	if prNumber = strings.TrimSpace(prNumber); prNumber != "" {
		head += " · PR #" + prNumber
	}
	return icon + " " + head + " — " + label
}

func FormatTaskLinks(prURL string) string {
	prURL = normalizeTaskPRURL(prURL)
	if prURL == "" {
		return ""
	}
	return "[Open PR](" + prURL + ")"
}

func normalizeTaskPRURL(raw string) string {
	prURL := strings.TrimSpace(raw)
	if prURL == "" {
		return ""
	}
	if rewritten := rewriteGitHubAPIPrURL(prURL); rewritten != "" {
		return rewritten
	}
	return prURL
}

func rewriteGitHubAPIPrURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)
	const marker = "api.github.com/repos/"
	idx := strings.Index(lower, marker)
	if idx < 0 {
		return ""
	}
	rest := trimmed[idx+len(marker):]
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) != 4 {
		return ""
	}
	owner, repo, pulls, number := parts[0], parts[1], parts[2], parts[3]
	if owner == "" || repo == "" || number == "" {
		return ""
	}
	if !strings.EqualFold(pulls, "pulls") {
		return ""
	}
	digits := number
	for i, r := range number {
		if r < '0' || r > '9' {
			digits = number[:i]
			break
		}
	}
	if digits == "" {
		return ""
	}
	return "https://github.com/" + owner + "/" + repo + "/pull/" + digits
}

func TaskCardHeader(envelope WebhookEnvelope, workflow string, status TaskStatus, icons map[string]string) string {
	repo := strings.TrimSpace(stringValue(envelope["repository"]))
	branch := strings.TrimSpace(stringValue(envelope["head_branch"]))
	if repo == "" || branch == "" {
		return ""
	}
	prNumber := strings.TrimSpace(stringValue(envelope["pr_number"]))
	return FormatTaskParent(repo, branch, prNumber, status, icons)
}

func HasOpenPRButton(buttons []channel.Button) bool {
	for _, b := range buttons {
		if b.Label == "Open PR" && strings.TrimSpace(b.URL) != "" {
			return true
		}
	}
	return false
}

func TaskInlineFallback(prURL, platform string, buttons []channel.Button) string {
	if normalizeTaskPRURL(prURL) == "" {
		return ""
	}
	if strings.EqualFold(strings.TrimSpace(platform), "discord") && HasOpenPRButton(buttons) {
		return ""
	}
	return FormatTaskLinks(prURL)
}

func TaskCardHeaderWithButtons(envelope WebhookEnvelope, workflow string, status TaskStatus, icons map[string]string, platform string, buttons []channel.Button) string {
	repo := strings.TrimSpace(stringValue(envelope["repository"]))
	branch := strings.TrimSpace(stringValue(envelope["head_branch"]))
	if repo == "" || branch == "" {
		return ""
	}
	prNumber := strings.TrimSpace(stringValue(envelope["pr_number"]))
	header := FormatTaskParent(repo, branch, prNumber, status, icons)
	if link := TaskInlineFallback(stringValue(envelope["pr_url"]), platform, buttons); link != "" {
		header += "\n" + link
	}
	return header
}

func WithTaskHeader(card string, envelope WebhookEnvelope, workflow string, status TaskStatus, icons map[string]string) string {
	card = stripRootOnlyFields(card, envelope)
	if header := TaskCardHeader(envelope, workflow, status, icons); header != "" {
		return header + "\n" + card
	}
	return card
}

func WithTaskHeaderWithButtons(card string, envelope WebhookEnvelope, workflow string, status TaskStatus, icons map[string]string, platform string, buttons []channel.Button) string {
	card = stripRootOnlyFields(card, envelope)
	if header := TaskCardHeaderWithButtons(envelope, workflow, status, icons, platform, buttons); header != "" {
		return header + "\n" + card
	}
	return card
}

type TaskOptions struct {
	Registry     *TaskThreadRegistry
	Icons        map[string]string
	Colors       map[string]int
	PRQueues     store.PRQueueRepo
	Endpoints    []config.EndpointConfig
	VerboseSteps bool
	// Skills injects per-repo skill packs at the top of each run's prompt;
	// nil leaves every prompt unchanged.
	Skills *skills.Injector
}

func (s *Server) recordTaskThread(ep config.EndpointConfig, envelope WebhookEnvelope, workCtx *WebhookWorkContext, status TaskStatus) {
	if s == nil || s.tasks == nil || workCtx == nil {
		return
	}
	repo, branch := TaskRepoBranch(workCtx.Key, envelope)
	if repo == "" || branch == "" {
		return
	}
	rec := s.tasks.Upsert(repo, branch, workCtx.RootMessageID, workCtx.ThreadID, status)
	if strings.TrimSpace(workCtx.PRKey) != "" {
		s.tasks.LinkPRThread(workCtx.PRKey, rec)
		s.refreshPhaseParentButtons(context.Background(), ep, workCtx.PRKey, envelope)
	}
}

func MissingTaskWorkflows(endpoints []config.EndpointConfig, repo string) []string {
	want := normalizeRepoKey(repo)
	present := make(map[string]bool, len(RequiredTaskWorkflows))
	for _, ep := range endpoints {
		if ep.Repository == "" {
			continue
		}
		if normalizeRepoKey(ep.Repository) != want || want == "" {
			continue
		}
		present[strings.TrimSpace(strings.ToLower(ep.Workflow))] = true
	}
	var missing []string
	for _, workflow := range RequiredTaskWorkflows {
		if !present[workflow] {
			missing = append(missing, workflow)
		}
	}
	return missing
}

type BranchPRResult struct {
	Found  bool
	Number string
	URL    string
	State  string
}

type BranchPRChecker func(ctx context.Context, repo, branch string) (BranchPRResult, error)

type BranchExistsChecker func(ctx context.Context, repo, branch string) (bool, error)

func ghBranchPRChecker(ctx context.Context, repo, branch string) (BranchPRResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gh", "pr", "list", "--repo", repo, "--head", branch, "--json", "number,url,state", "--limit", "1")
	out, err := cmd.Output()
	if err != nil {
		return BranchPRResult{}, fmt.Errorf("webhook: fallback poll gh pr list: %w", err)
	}
	return parseBranchPRList(out)
}

func ghBranchExistsChecker(ctx context.Context, repo, branch string) (bool, error) {
	repo = strings.TrimSpace(repo)
	branch = strings.TrimSpace(branch)
	if repo == "" || branch == "" {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gh", "api", "repos/"+repo+"/branches/"+branch, "--silent")
	out, err := cmd.CombinedOutput()
	return classifyBranchCheckResult(out, err)
}

func classifyBranchCheckResult(out []byte, err error) (bool, error) {
	if err == nil {
		return true, nil
	}
	if errors.Is(err, exec.ErrNotFound) {
		return false, fmt.Errorf("webhook: branch check gh api: %w", err)
	}
	msg := strings.ToLower(strings.TrimSpace(string(out)))
	if strings.Contains(msg, "404") || strings.Contains(msg, "not found") || strings.Contains(msg, "no such") {
		return false, nil
	}
	if msg != "" {
		return false, fmt.Errorf("webhook: branch check gh api: %v: %s", err, clipTaskField(strings.TrimSpace(string(out)), 200))
	}
	return false, fmt.Errorf("webhook: branch check gh api: %w", err)
}

func parseBranchPRList(out []byte) (BranchPRResult, error) {
	var rows []struct {
		Number int    `json:"number"`
		URL    string `json:"url"`
		State  string `json:"state"`
	}
	if err := json.Unmarshal(out, &rows); err != nil {
		return BranchPRResult{}, fmt.Errorf("webhook: fallback poll decode: %w", err)
	}
	if len(rows) == 0 {
		return BranchPRResult{}, nil
	}
	return BranchPRResult{
		Found:  true,
		Number: fmt.Sprintf("%d", rows[0].Number),
		URL:    strings.TrimSpace(rows[0].URL),
		State:  strings.TrimSpace(rows[0].State),
	}, nil
}

func FormatFallbackFinding(repo, branch string, result BranchPRResult) string {
	head := strings.TrimSpace(repo) + "#" + strings.TrimSpace(branch)
	if !result.Found {
		return "📨 Fallback poll: no open PR found for " + head + "."
	}
	line := "📨 Fallback poll: PR #" + strings.TrimSpace(result.Number) + " (" + strings.TrimSpace(result.State) + ") for " + head + "."
	if strings.TrimSpace(result.URL) != "" {
		line += " " + FormatTaskLinks(result.URL)
	}
	return line
}

func FallbackDue(lastEventAt time.Time, now time.Time, after time.Duration) bool {
	if after <= 0 {
		return false
	}
	if lastEventAt.IsZero() {
		return false
	}
	return !now.Before(lastEventAt.Add(after))
}

func clipTaskField(s string, max int) string {
	if max <= 0 || utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}

const taskCallbackPrefix = "task:"

const taskCallbackLimit = 100

func TaskThreadURL(platform, guildID, threadID string) string {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return ""
	}
	if strings.Contains(threadID, "://") {
		return threadID
	}
	if !strings.EqualFold(strings.TrimSpace(platform), "discord") {
		return ""
	}
	if guildID = strings.TrimSpace(guildID); guildID == "" {
		return "https://discord.com/channels/_/" + threadID
	}
	return "https://discord.com/channels/" + guildID + "/" + threadID
}

func TaskLinkButtons(platform, guildID, prURL, threadID string) []channel.Button {
	var buttons []channel.Button
	if normalized := normalizeTaskPRURL(prURL); normalized != "" {
		buttons = append(buttons, channel.Button{Label: "Open PR", URL: normalized, Row: 1})
	}
	if url := TaskThreadURL(platform, guildID, threadID); url != "" {
		buttons = append(buttons, channel.Button{Label: "Open thread", URL: url, Row: 1})
	}
	return buttons
}

func TaskActionButtons(repo, branch string) []channel.Button {
	return TaskActionButtonsWithMerge(repo, branch, true)
}

func TaskActionButtonsWithMerge(repo, branch string, mergeEnabled bool) []channel.Button {
	repo = strings.TrimSpace(repo)
	branch = strings.TrimSpace(branch)
	if repo == "" || branch == "" {
		return nil
	}
	key := TaskThreadKey(repo, branch)
	mergeID := "task:merge:" + key
	redispatchID := "task:redispatch:" + key
	if utf8.RuneCountInString(mergeID) > taskCallbackLimit || utf8.RuneCountInString(redispatchID) > taskCallbackLimit {
		return nil
	}
	return []channel.Button{
		{Label: "Merge", Value: mergeID, Row: 1, Disabled: !mergeEnabled},
		{Label: "Re-dispatch", Value: redispatchID, Row: 1},
	}
}

// TaskPRActionButtons are the actions of a PR phase card: Merge, Review and
// Re-dispatch. A dispatch card with no PR yet keeps TaskActionButtons.
func TaskPRActionButtons(repo, branch string, mergeEnabled bool) []channel.Button {
	buttons := TaskActionButtonsWithMerge(repo, branch, mergeEnabled)
	if len(buttons) != 2 {
		return buttons
	}
	reviewID := "task:review:" + TaskThreadKey(strings.TrimSpace(repo), strings.TrimSpace(branch))
	if utf8.RuneCountInString(reviewID) > taskCallbackLimit {
		return buttons
	}
	return []channel.Button{buttons[0], {Label: "Review", Value: reviewID, Row: 1}, buttons[1]}
}

func TaskParentButtons(platform, guildID string, envelope WebhookEnvelope, repo, branch, threadID string) []channel.Button {
	if repo == "" || branch == "" {
		repo = strings.TrimSpace(stringValue(envelope["repository"]))
		branch = strings.TrimSpace(stringValue(envelope["head_branch"]))
	}
	if repo == "" || branch == "" {
		return nil
	}
	prURL := strings.TrimSpace(stringValue(envelope["pr_url"]))
	buttons := TaskLinkButtons(platform, guildID, prURL, threadID)
	buttons = append(buttons, TaskActionButtons(repo, branch)...)
	return buttons
}

func ParseTaskCallback(data string) (string, string, string, bool) {
	trimmed := strings.TrimSpace(data)
	if !strings.HasPrefix(trimmed, taskCallbackPrefix) {
		return "", "", "", false
	}
	rest := strings.TrimPrefix(trimmed, taskCallbackPrefix)
	action := ""
	if strings.HasPrefix(rest, "merge:") {
		action = "merge"
		rest = strings.TrimPrefix(rest, "merge:")
	} else if strings.HasPrefix(rest, "redispatch:") {
		action = "redispatch"
		rest = strings.TrimPrefix(rest, "redispatch:")
	} else if strings.HasPrefix(rest, "review:") {
		action = "review"
		rest = strings.TrimPrefix(rest, "review:")
	} else {
		return "", "", "", false
	}
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return "", "", "", false
	}
	repo, branch, ok := strings.Cut(rest, "#")
	repo = strings.TrimSpace(repo)
	branch = strings.TrimSpace(branch)
	if !ok || repo == "" || branch == "" {
		return "", "", "", false
	}
	return action, repo, branch, true
}
