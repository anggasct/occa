package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anggasct/occa/internal/attribution"
	"github.com/anggasct/occa/internal/channel"
	"github.com/anggasct/occa/internal/relay"
	"github.com/anggasct/occa/internal/store"
)

type fakeReplyCtx struct {
	mu      sync.Mutex
	sends   []string
	buttons [][]channel.Button
	edits   []string
}

func (f *fakeReplyCtx) SendTyping() error { return nil }
func (f *fakeReplyCtx) Send(text string) (channel.MessageRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sends = append(f.sends, text)
	return fakeRef{id: "1"}, nil
}
func (f *fakeReplyCtx) Edit(ref channel.MessageRef, text string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.edits = append(f.edits, text)
	return nil
}
func (f *fakeReplyCtx) EditWithButtons(ref channel.MessageRef, text string, buttons []channel.Button) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.edits = append(f.edits, text)
	f.buttons = append(f.buttons, buttons)
	return nil
}
func (f *fakeReplyCtx) SendWithButtons(text string, buttons []channel.Button) (channel.MessageRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sends = append(f.sends, text)
	f.buttons = append(f.buttons, buttons)
	return fakeRef{id: "1"}, nil
}

func (f *fakeReplyCtx) sentText() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.sends, "\n")
}

type fakeRef struct{ id string }

func (f fakeRef) ID() string { return f.id }

// pendingResponse pairs the event stream and dispatch-completion channel of
// one in-flight response, so several responses can share one fake client.
type pendingResponse struct {
	events       chan relay.Event
	dispatchDone chan struct{}
}

type fakeRelayClient struct {
	sessionID          string
	lastMsg            string
	rawMsg             string
	lastCmd            string
	providers          relay.Providers
	providersErr       error
	lastModel          *relay.ModelRef
	providerCalls      int
	sendCalls          int
	createSessionCalls int
	commands           []relay.CommandInfo
	commandsErr        error
	blockSend          chan struct{}
	sessionSeq         int
	deltaBeforeDone    string
	abortCalls         []string
	abortErr           error
	sessionInfo        *relay.SessionInfo
	sessionInfoErr     error

	summarizeCalls   []struct{ sessionID, providerID, modelID string }
	summarizeErr     error
	revertCalls      []struct{ sessionID, messageID string }
	revertErr        error
	unrevertCalls    []string
	unrevertErr      error
	messages         []relay.MessageInfo
	listMessagesErr  error
	agents           []relay.AgentInfo
	agentsErr        error
	switchAgentCalls []struct{ sessionID, name string }
	switchAgentErr   error

	customEvents []relay.Event

	sendErr              error
	missingSessions      map[string]bool
	incompleteStream     bool
	closeEventsOnSendErr bool

	mu           sync.Mutex
	responses    []pendingResponse
	dispatchDone chan struct{}
}

func (f *fakeRelayClient) CreateSession(_ context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createSessionCalls++
	f.sessionID = fmt.Sprintf("sess-%d", f.sessionSeq)
	f.sessionSeq++
	return f.sessionID, nil
}
func (f *fakeRelayClient) GetSession(_ context.Context, _ string) (*relay.SessionInfo, error) {
	if f.sessionInfoErr != nil {
		return nil, f.sessionInfoErr
	}
	if f.sessionInfo != nil {
		return f.sessionInfo, nil
	}
	return &relay.SessionInfo{}, nil
}
func (f *fakeRelayClient) SessionExists(_ context.Context, sessionID string) (bool, error) {
	if f.missingSessions[sessionID] {
		return false, nil
	}
	return true, nil
}
func (f *fakeRelayClient) AbortSession(_ context.Context, sessionID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.abortCalls = append(f.abortCalls, sessionID)
	return f.abortErr
}
func (f *fakeRelayClient) SendMessage(_ context.Context, _, text string, model *relay.ModelRef, _ []relay.Attachment) error {
	f.mu.Lock()
	f.sendCalls++
	f.rawMsg = text
	if model != nil {
		copy := *model
		f.lastModel = &copy
	} else {
		f.lastModel = nil
	}
	if idx := strings.Index(text, "\n\n—\nOCCA"); idx >= 0 {
		text = text[:idx]
	}
	f.lastMsg = text
	sendErr := f.sendErr
	closeEvents := f.closeEventsOnSendErr
	f.mu.Unlock()
	if sendErr != nil {
		if closeEvents {
			f.closePendingResponse()
		}
		return sendErr
	}
	if f.deltaBeforeDone != "" {
		f.finishResponseWithDelta(f.deltaBeforeDone)
	} else {
		f.finishResponse()
	}
	return nil
}

// closePendingResponse simulates a dropped connection: the event channel
// closes without a done event (the streamer reports an incomplete stream)
// while the dispatch call itself fails.
func (f *fakeRelayClient) closePendingResponse() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.responses) == 0 {
		return
	}
	resp := f.responses[0]
	f.responses = f.responses[1:]
	close(resp.events)
	close(resp.dispatchDone)
}

func (f *fakeRelayClient) finishResponseWithDelta(delta string) {
	if f.blockSend != nil {
		<-f.blockSend
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.responses) == 0 {
		return
	}
	resp := f.responses[0]
	f.responses = f.responses[1:]
	resp.events <- relay.Event{Type: relay.EventDelta, Delta: delta}
	resp.events <- relay.Event{Type: "done"}
	close(resp.events)
	close(resp.dispatchDone)
}

func (f *fakeRelayClient) finishResponse() {
	if f.blockSend != nil {
		<-f.blockSend
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.responses) == 0 {
		return
	}
	resp := f.responses[0]
	f.responses = f.responses[1:]
	for _, ev := range f.customEvents {
		resp.events <- ev
	}
	if !f.incompleteStream {
		resp.events <- relay.Event{Type: "done"}
	}
	close(resp.events)
	close(resp.dispatchDone)
}
func (f *fakeRelayClient) Providers(_ context.Context) (relay.Providers, error) {
	f.providerCalls++
	return f.providers, f.providersErr
}
func (f *fakeRelayClient) AnswerQuestion(_ context.Context, _ string, _ [][]string) error { return nil }
func (f *fakeRelayClient) RejectQuestion(_ context.Context, _ string) error               { return nil }
func (f *fakeRelayClient) ReplyPermission(_ context.Context, _ string, _ relay.PermissionReply) error {
	return nil
}
func (f *fakeRelayClient) ListCommands(_ context.Context) ([]relay.CommandInfo, error) {
	return f.commands, f.commandsErr
}
func (f *fakeRelayClient) SummarizeSession(_ context.Context, sessionID, providerID, modelID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.summarizeCalls = append(f.summarizeCalls, struct{ sessionID, providerID, modelID string }{sessionID, providerID, modelID})
	return f.summarizeErr
}
func (f *fakeRelayClient) RevertMessage(_ context.Context, sessionID, messageID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revertCalls = append(f.revertCalls, struct{ sessionID, messageID string }{sessionID, messageID})
	return f.revertErr
}
func (f *fakeRelayClient) UnrevertSession(_ context.Context, sessionID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unrevertCalls = append(f.unrevertCalls, sessionID)
	return f.unrevertErr
}
func (f *fakeRelayClient) ListMessages(_ context.Context, _ string) ([]relay.MessageInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listMessagesErr != nil {
		return nil, f.listMessagesErr
	}
	return f.messages, nil
}
func (f *fakeRelayClient) ListAgents(_ context.Context) ([]relay.AgentInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.agents, f.agentsErr
}
func (f *fakeRelayClient) SwitchAgent(_ context.Context, sessionID, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.switchAgentCalls = append(f.switchAgentCalls, struct{ sessionID, name string }{sessionID, name})
	return f.switchAgentErr
}
func (f *fakeRelayClient) RunCommand(_ context.Context, _, cmd string) error {
	f.lastCmd = cmd
	f.finishResponse()
	return nil
}
func (f *fakeRelayClient) Events(_ context.Context, _ string) (<-chan relay.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := pendingResponse{events: make(chan relay.Event, 1), dispatchDone: make(chan struct{})}
	f.responses = append(f.responses, resp)
	f.dispatchDone = resp.dispatchDone
	return resp.events, nil
}

func waitForDispatch(t *testing.T, client *fakeRelayClient) {
	t.Helper()
	client.mu.Lock()
	dispatchDone := client.dispatchDone
	client.mu.Unlock()
	select {
	case <-dispatchDone:
	case <-time.After(time.Second):
		t.Fatal("dispatch did not complete")
	}
}

func waitForResponse(t *testing.T, r *Router) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		r.responses.mu.Lock()
		active := len(r.responses.active)
		r.responses.mu.Unlock()
		if active == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("response did not finish")
}

type fakeOverrideRepo struct {
	overrides map[string]*store.UserOverride
	getErr    error
}

func newFakeOverrideRepo() *fakeOverrideRepo {
	return &fakeOverrideRepo{overrides: make(map[string]*store.UserOverride)}
}

func (f *fakeOverrideRepo) key(platform, channelID, userID string) string {
	return platform + ":" + channelID + ":" + userID
}

func (f *fakeOverrideRepo) Get(_ context.Context, platform, channelID, userID string) (*store.UserOverride, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.overrides[f.key(platform, channelID, userID)], nil
}

func (f *fakeOverrideRepo) UpsertModel(_ context.Context, platform, channelID, userID, model string) error {
	k := f.key(platform, channelID, userID)
	o, ok := f.overrides[k]
	if !ok {
		o = &store.UserOverride{ChannelID: channelID, Platform: platform, UserID: userID}
		f.overrides[k] = o
	}
	o.Model = model
	return nil
}

func (f *fakeOverrideRepo) UpsertAgent(_ context.Context, platform, channelID, userID, agent string) error {
	k := f.key(platform, channelID, userID)
	o, ok := f.overrides[k]
	if !ok {
		o = &store.UserOverride{ChannelID: channelID, Platform: platform, UserID: userID}
		f.overrides[k] = o
	}
	o.Agent = agent
	return nil
}

func (f *fakeOverrideRepo) Delete(_ context.Context, platform, channelID, userID string) error {
	delete(f.overrides, f.key(platform, channelID, userID))
	return nil
}

func (f *fakeOverrideRepo) ListByChannel(_ context.Context, platform, channelID string) ([]store.UserOverride, error) {
	var result []store.UserOverride
	for _, o := range f.overrides {
		if o.Platform == platform && o.ChannelID == channelID {
			result = append(result, *o)
		}
	}
	return result, nil
}

type fakeChannelRepo struct {
	mu       sync.Mutex
	channels map[string]*store.Channel
	getErr   error
	getCalls int
}

func newFakeChannelRepo() *fakeChannelRepo {
	return &fakeChannelRepo{channels: make(map[string]*store.Channel)}
}

func (f *fakeChannelRepo) key(platform, channelID string) string { return platform + ":" + channelID }

func (f *fakeChannelRepo) Get(_ context.Context, platform, channelID string) (*store.Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.channels[f.key(platform, channelID)], nil
}

func (f *fakeChannelRepo) channel(platform, channelID string) *store.Channel {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := f.key(platform, channelID)
	ch := f.channels[k]
	if ch == nil {
		ch = &store.Channel{ChannelID: channelID, Platform: platform, ListenMode: "mention"}
		f.channels[k] = ch
	}
	return ch
}

func (f *fakeChannelRepo) UpsertModel(_ context.Context, platform, channelID, model string) error {
	f.channel(platform, channelID).Model = model
	return nil
}

func (f *fakeChannelRepo) UpsertAgent(_ context.Context, platform, channelID, agent string) error {
	f.channel(platform, channelID).Agent = agent
	return nil
}

func (f *fakeChannelRepo) UpsertListenMode(_ context.Context, platform, channelID, listenMode string) error {
	f.channel(platform, channelID).ListenMode = listenMode
	return nil
}

func (f *fakeChannelRepo) UpsertWorkdir(_ context.Context, platform, channelID, workdir string) error {
	f.channel(platform, channelID).Workdir = workdir
	return nil
}

type fakeStore struct {
	sessionRepo     *fakeSessionRepo
	channelRepo     *fakeChannelRepo
	overrideRepo    *fakeOverrideRepo
	scheduleRepo    *fakeScheduleRepo
	progressNotices *fakeProgressNoticeRepo
	threadConfigs   *fakeThreadConfigRepo
	permissionRules *fakePermissionRuleRepo
	usage           *fakeUsageRepo
	recoveryEvents  *fakeRecoveryEventRepo
}

func (f *fakeStore) SessionRepo() store.SessionRepo   { return f.sessionRepo }
func (f *fakeStore) ChannelRepo() store.ChannelRepo   { return f.channelRepo }
func (f *fakeStore) OverrideRepo() store.OverrideRepo { return f.overrideRepo }
func (f *fakeStore) ScheduleRepo() store.ScheduleRepo { return f.scheduleRepo }
func (f *fakeStore) ProgressNoticeRepo() store.ProgressNoticeRepo {
	if f.progressNotices == nil {
		return newFakeProgressNoticeRepo()
	}
	return f.progressNotices
}
func (f *fakeStore) ThreadConfigRepo() store.ThreadConfigRepo {
	if f.threadConfigs == nil {
		f.threadConfigs = newFakeThreadConfigRepo(f.channelRepo)
	}
	return f.threadConfigs
}
func (f *fakeStore) PermissionRuleRepo() store.PermissionRuleRepo {
	if f.permissionRules == nil {
		f.permissionRules = newFakePermissionRuleRepo()
	}
	return f.permissionRules
}
func (f *fakeStore) UsageRepo() store.UsageRepo {
	if f.usage == nil {
		return nil
	}
	return f.usage
}
func (f *fakeStore) WebhookDeliveryRepo() store.WebhookDeliveryRepo { return nil }

func (f *fakeStore) PRQueueRepo() store.PRQueueRepo             { return nil }
func (f *fakeStore) WebhookReplayRepo() store.WebhookReplayRepo { return nil }

func (f *fakeStore) RecoveryEventRepo() store.RecoveryEventRepo {
	if f.recoveryEvents == nil {
		f.recoveryEvents = newFakeRecoveryEventRepo()
	}
	return f.recoveryEvents
}
func (f *fakeStore) Close() error { return nil }

type fakePermissionRuleRepo struct {
	mu        sync.Mutex
	rules     []store.PermissionRule
	nextID    int64
	addErr    error
	matchErr  error
	listErr   error
	deleteErr error
}

func newFakePermissionRuleRepo() *fakePermissionRuleRepo {
	return &fakePermissionRuleRepo{}
}

func ownerKey(owner store.PermissionOwner) string {
	return owner.Platform + "|" + owner.ChannelID + "|" + owner.ThreadID + "|" + owner.UserID
}

func (f *fakePermissionRuleRepo) Add(_ context.Context, owner store.PermissionOwner, tool string, patterns []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.addErr != nil {
		return 0, f.addErr
	}
	canonical := store.CanonicalizePatterns(patterns)
	for _, rule := range f.rules {
		if ownerKey(owner) == ownerKey(store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}) && rule.Tool == tool && rule.Patterns == canonical {
			return rule.ID, nil
		}
	}
	f.nextID++
	rule := store.PermissionRule{ID: f.nextID, Platform: owner.Platform, ChannelID: owner.ChannelID, ThreadID: owner.ThreadID, UserID: owner.UserID, Tool: tool, Patterns: canonical}
	f.rules = append([]store.PermissionRule{rule}, f.rules...)
	return rule.ID, nil
}

func (f *fakePermissionRuleRepo) ListByOwner(_ context.Context, owner store.PermissionOwner) ([]store.PermissionRule, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []store.PermissionRule
	for _, rule := range f.rules {
		if ownerKey(owner) == ownerKey(store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}) {
			out = append(out, rule)
		}
	}
	return out, nil
}

func (f *fakePermissionRuleRepo) ListVisible(_ context.Context, owner store.PermissionOwner) ([]store.PermissionRule, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	channelOwner := store.PermissionOwner{Platform: owner.Platform, ChannelID: owner.ChannelID}
	var out []store.PermissionRule
	for _, rule := range f.rules {
		ruleOwner := store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}
		if ownerKey(owner) == ownerKey(ruleOwner) || ownerKey(channelOwner) == ownerKey(ruleOwner) {
			out = append(out, rule)
		}
	}
	return out, nil
}

func (f *fakePermissionRuleRepo) DeleteByID(_ context.Context, owner store.PermissionOwner, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteErr != nil {
		return f.deleteErr
	}
	for i := range f.rules {
		rule := f.rules[i]
		if rule.ID == id && ownerKey(owner) == ownerKey(store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}) {
			f.rules = append(f.rules[:i], f.rules[i+1:]...)
			break
		}
	}
	return nil
}

func (f *fakePermissionRuleRepo) ClearByOwner(_ context.Context, owner store.PermissionOwner) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var kept []store.PermissionRule
	for _, rule := range f.rules {
		if ownerKey(owner) != ownerKey(store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}) {
			kept = append(kept, rule)
		}
	}
	f.rules = kept
	return nil
}

func (f *fakePermissionRuleRepo) Match(_ context.Context, owner store.PermissionOwner, tool string, patterns []string) (*store.PermissionRule, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.matchErr != nil {
		return nil, f.matchErr
	}
	canonical := store.CanonicalizePatterns(patterns)
	for _, rule := range f.rules {
		if ownerKey(owner) == ownerKey(store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}) && rule.Tool == tool && rule.Patterns == canonical {
			copy := rule
			return &copy, nil
		}
	}
	if owner.ThreadID != "" || owner.UserID != "" {
		chanOwner := store.PermissionOwner{Platform: owner.Platform, ChannelID: owner.ChannelID}
		for _, rule := range f.rules {
			if ownerKey(chanOwner) == ownerKey(store.PermissionOwner{Platform: rule.Platform, ChannelID: rule.ChannelID, ThreadID: rule.ThreadID, UserID: rule.UserID}) && rule.Tool == tool && rule.Patterns == canonical {
				copy := rule
				return &copy, nil
			}
		}
	}
	return nil, nil
}

var _ store.PermissionRuleRepo = (*fakePermissionRuleRepo)(nil)

type fakeProgressNoticeRepo struct {
	mu      sync.Mutex
	notices []store.ProgressNotice
	puts    []progressNoticePut
	deletes []progressNoticeDelete
	listErr error
}

type progressNoticePut struct {
	platform, channelID, threadID, messageID string
}

type progressNoticeDelete struct {
	platform, channelID, threadID, messageID string
}

func newFakeProgressNoticeRepo() *fakeProgressNoticeRepo {
	return &fakeProgressNoticeRepo{}
}

func (f *fakeProgressNoticeRepo) Put(_ context.Context, platform, channelID, threadID, messageID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.puts = append(f.puts, progressNoticePut{platform, channelID, threadID, messageID})
	return nil
}

func (f *fakeProgressNoticeRepo) List(_ context.Context) ([]store.ProgressNotice, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]store.ProgressNotice(nil), f.notices...), nil
}

func (f *fakeProgressNoticeRepo) Delete(_ context.Context, platform, channelID, threadID, messageID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, progressNoticeDelete{platform, channelID, threadID, messageID})
	for i := range f.notices {
		if f.notices[i].Platform == platform && f.notices[i].ChannelID == channelID && f.notices[i].ThreadID == threadID && f.notices[i].MessageID == messageID {
			f.notices = append(f.notices[:i], f.notices[i+1:]...)
			break
		}
	}
	return nil
}

var _ store.ProgressNoticeRepo = (*fakeProgressNoticeRepo)(nil)

type fakeThreadConfigRepo struct {
	configs    map[string]*store.ThreadConfig
	channels   *fakeChannelRepo
	getCalls   int
	writeCalls int
	getErr     error
}

func newFakeThreadConfigRepo(channels *fakeChannelRepo) *fakeThreadConfigRepo {
	return &fakeThreadConfigRepo{configs: make(map[string]*store.ThreadConfig), channels: channels}
}

func (f *fakeThreadConfigRepo) key(platform, channelID, threadID string) string {
	return platform + ":" + channelID + ":" + threadID
}

func (f *fakeThreadConfigRepo) Get(_ context.Context, platform, channelID, threadID string) (*store.ThreadConfig, error) {
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.configs[f.key(platform, channelID, threadID)], nil
}

func (f *fakeThreadConfigRepo) threadConfig(platform, channelID, threadID string) *store.ThreadConfig {
	k := f.key(platform, channelID, threadID)
	tc := f.configs[k]
	if tc == nil {
		tc = &store.ThreadConfig{Platform: platform, ChannelID: channelID, ThreadID: threadID}
		f.configs[k] = tc
	}
	return tc
}

func (f *fakeThreadConfigRepo) UpsertWorkdir(_ context.Context, platform, channelID, threadID, workdir string) error {
	f.writeCalls++
	f.threadConfig(platform, channelID, threadID).Workdir = workdir
	return nil
}

func (f *fakeThreadConfigRepo) UpsertModel(_ context.Context, platform, channelID, threadID, model string) error {
	f.writeCalls++
	f.threadConfig(platform, channelID, threadID).Model = model
	return nil
}

func (f *fakeThreadConfigRepo) UpsertListenMode(_ context.Context, platform, channelID, threadID, mode string) error {
	f.writeCalls++
	f.threadConfig(platform, channelID, threadID).ListenMode = mode
	return nil
}

func (f *fakeThreadConfigRepo) SnapshotFromChannel(_ context.Context, platform, channelID, threadID, defaultWorkdir string) error {
	f.writeCalls++
	if f.configs[f.key(platform, channelID, threadID)] != nil {
		return nil
	}
	tc := f.threadConfig(platform, channelID, threadID)
	var ch *store.Channel
	if f.channels != nil {
		ch = f.channels.channels[f.channels.key(platform, channelID)]
	}
	if ch != nil {
		tc.Workdir = ch.Workdir
		tc.Model = ch.Model
		tc.ListenMode = ch.ListenMode
	} else {
		tc.Workdir = defaultWorkdir
		tc.ListenMode = "mention"
	}
	return nil
}

var _ store.ThreadConfigRepo = (*fakeThreadConfigRepo)(nil)

type fakeScheduleRepo struct{}

func (f *fakeScheduleRepo) Create(_ context.Context, s *store.Schedule) (int64, error) { return 1, nil }
func (f *fakeScheduleRepo) Delete(_ context.Context, _, _ string, _ int64) error       { return nil }
func (f *fakeScheduleRepo) List(_ context.Context, _, _ string) ([]store.Schedule, error) {
	return nil, nil
}
func (f *fakeScheduleRepo) ListAll(_ context.Context) ([]store.Schedule, error) { return nil, nil }
func (f *fakeScheduleRepo) ListSchedules(_ context.Context, _, _ string) ([]store.Schedule, error) {
	return nil, nil
}
func (f *fakeScheduleRepo) RemoveSchedule(_ context.Context, _, _ string, _ int64) error { return nil }
func (f *fakeScheduleRepo) Attribute(_ context.Context, _ int64, _, _ string) error      { return nil }
func (f *fakeScheduleRepo) SweepPending(_ context.Context) (int64, error)                { return 0, nil }

type fakeSessionRepo struct {
	activeID   string
	activePID  int
	activeBy   map[string]string
	activePIDs map[string]int
	titles     map[string]string
	sessions   []store.Session
	models     map[string]string
	takeover   map[string]takeoverMark
	roots      map[string]store.ThreadRootCard
	parked     map[string]parkMark
	deletes    []int64
}

type parkMark struct {
	reason string
}

type takeoverMark struct {
	sessionID string
	pid       int
	seed      string
}

func (f *fakeSessionRepo) takeoverKey(platform, channelID, threadID string) string {
	return platform + ":" + channelID + ":" + threadID
}

func (f *fakeSessionRepo) MarkTakeoverEligible(_ context.Context, platform, channelID, threadID, sessionID string, agentPID int, seed string) error {
	key := f.sessionKey(platform, channelID, threadID, "")
	tkey := f.takeoverKey(platform, channelID, threadID)
	if _, owned := f.activeBy[key]; owned {
		if _, marked := f.takeover[tkey]; !marked {
			return nil
		}
	}
	if f.takeover == nil {
		f.takeover = make(map[string]takeoverMark)
	}
	f.takeover[tkey] = takeoverMark{sessionID: sessionID, pid: agentPID, seed: seed}
	if f.activeBy == nil {
		f.activeBy = make(map[string]string)
	}
	f.activeBy[key] = sessionID
	return nil
}

func (f *fakeSessionRepo) ClearTakeoverEligible(_ context.Context, platform, channelID, threadID string) error {
	delete(f.takeover, f.takeoverKey(platform, channelID, threadID))
	return nil
}

func (f *fakeSessionRepo) TakeoverCandidate(_ context.Context, platform, channelID, threadID string) (*store.TakeoverCandidate, error) {
	mark, ok := f.takeover[f.takeoverKey(platform, channelID, threadID)]
	if !ok {
		return nil, nil
	}
	if f.activeBy[f.sessionKey(platform, channelID, threadID, "")] != mark.sessionID {
		return nil, nil
	}
	return &store.TakeoverCandidate{SessionID: mark.sessionID, AgentPID: mark.pid, Seed: mark.seed}, nil
}

func (f *fakeSessionRepo) LinkThreadRoot(_ context.Context, platform, channelID, threadID, messageID, channel, card string) error {
	if f.roots == nil {
		f.roots = make(map[string]store.ThreadRootCard)
	}
	f.roots[f.takeoverKey(platform, channelID, threadID)] = store.ThreadRootCard{MessageID: messageID, Channel: channel, Card: card}
	return nil
}

func (f *fakeSessionRepo) ThreadRoot(_ context.Context, platform, channelID, threadID string) (*store.ThreadRootCard, error) {
	root, ok := f.roots[f.takeoverKey(platform, channelID, threadID)]
	if !ok {
		return nil, nil
	}
	return &root, nil
}

func (f *fakeSessionRepo) sessionKey(platform, channelID, threadID, userID string) string {
	return platform + ":" + channelID + ":" + threadID + ":" + userID
}

func (f *fakeSessionRepo) Active(_ context.Context, platform, channelID, threadID, userID string) (string, int, error) {
	if f.activeBy == nil {
		return f.activeID, f.activePID, nil
	}
	id := f.activeBy[f.sessionKey(platform, channelID, threadID, userID)]
	pid := 0
	if f.activePIDs != nil {
		pid = f.activePIDs[f.sessionKey(platform, channelID, threadID, userID)]
	}
	return id, pid, nil
}

func (f *fakeSessionRepo) SetActive(_ context.Context, platform, channelID, threadID, userID, sessionID string, agentPID int) error {
	f.activeID = sessionID
	f.activePID = agentPID
	if f.activeBy == nil {
		f.activeBy = make(map[string]string)
	}
	if f.activePIDs == nil {
		f.activePIDs = make(map[string]int)
	}
	f.activeBy[f.sessionKey(platform, channelID, threadID, userID)] = sessionID
	f.activePIDs[f.sessionKey(platform, channelID, threadID, userID)] = agentPID
	if f.parked != nil {
		delete(f.parked, f.sessionKey(platform, channelID, threadID, userID))
	}
	if len(f.sessions) > 0 {
		for i := range f.sessions {
			f.sessions[i].Active = (f.sessions[i].AgentSessionID == sessionID)
			if f.sessions[i].Active {
				f.sessions[i].Parked = false
				f.sessions[i].ParkReason = ""
			}
		}
	}
	return nil
}

func (f *fakeSessionRepo) SweepActive(_ context.Context, alive func(pid int) bool) (int, error) {
	stale := make(map[string]bool)
	for key, pid := range f.activePIDs {
		if pid <= 0 || alive == nil || !alive(pid) {
			stale[f.activeBy[key]] = true
			delete(f.activeBy, key)
			delete(f.activePIDs, key)
		}
	}
	if f.activePIDs == nil && f.activeID != "" && (f.activePID <= 0 || alive == nil || !alive(f.activePID)) {
		stale[f.activeID] = true
		f.activeID = ""
		f.activePID = 0
	}
	for i := range f.sessions {
		if f.sessions[i].Active && stale[f.sessions[i].AgentSessionID] {
			f.sessions[i].Active = false
		}
	}
	return len(stale), nil
}

func (f *fakeSessionRepo) Deactivate(_ context.Context, platform, channelID, threadID, userID string) error {
	f.activeID = ""
	if f.activeBy != nil {
		delete(f.activeBy, f.sessionKey(platform, channelID, threadID, userID))
	}
	if f.activePIDs != nil {
		delete(f.activePIDs, f.sessionKey(platform, channelID, threadID, userID))
	}
	if len(f.sessions) > 0 {
		for i := range f.sessions {
			f.sessions[i].Active = false
		}
	}
	return nil
}

func (f *fakeSessionRepo) SetTitle(ctx context.Context, id int64, title string) error {
	if f.titles == nil {
		f.titles = make(map[string]string)
	}
	if len(f.sessions) > 0 {
		for i := range f.sessions {
			if f.sessions[i].ID == id || f.sessions[i].AgentSessionID == f.activeID {
				f.sessions[i].Title = title
				f.titles[f.sessions[i].AgentSessionID] = title
				return nil
			}
		}
	}
	sessions, _ := f.List(ctx, "telegram", "chat1")
	for _, s := range sessions {
		if s.ID == id {
			f.titles[s.AgentSessionID] = title
			return nil
		}
	}
	if f.activeID != "" {
		f.titles[f.activeID] = title
	}
	return nil
}

func (f *fakeSessionRepo) List(_ context.Context, platform, channelID string) ([]store.Session, error) {
	if len(f.sessions) > 0 {
		return f.sessions, nil
	}
	if f.activeBy == nil {
		if f.activeID != "" {
			return []store.Session{{ID: 1, AgentSessionID: f.activeID, Active: true, Title: f.titles[f.activeID]}}, nil
		}
		return nil, nil
	}
	prefix := platform + ":" + channelID + ":"
	var sessions []store.Session
	for key, id := range f.activeBy {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		parts := strings.SplitN(strings.TrimPrefix(key, prefix), ":", 2)
		threadID, userID := "", ""
		if len(parts) == 2 {
			threadID, userID = parts[0], parts[1]
		}
		sessID := int64(len(sessions) + 1)
		sessions = append(sessions, store.Session{
			ID:             sessID,
			AgentSessionID: id,
			Active:         true,
			ThreadID:       threadID,
			UserID:         userID,
			Title:          f.titles[id],
		})
	}
	return sessions, nil
}

func (f *fakeSessionRepo) ListConversation(_ context.Context, platform, channelID, threadID, userID string) ([]store.Session, error) {
	if len(f.sessions) > 0 {
		var filtered []store.Session
		for _, s := range f.sessions {
			if (s.Platform == "" || s.Platform == platform) &&
				(s.ChannelID == "" || s.ChannelID == channelID) &&
				(s.ThreadID == "" || s.ThreadID == threadID) &&
				(s.UserID == "" || s.UserID == userID) {
				filtered = append(filtered, s)
			}
		}
		// Mirror the real store's ORDER BY created_at DESC.
		sort.SliceStable(filtered, func(i, j int) bool {
			return filtered[i].CreatedAt > filtered[j].CreatedAt
		})
		return filtered, nil
	}
	if f.activeBy == nil {
		if f.activeID != "" {
			return []store.Session{{ID: 1, AgentSessionID: f.activeID, Active: true, Title: f.titles[f.activeID]}}, nil
		}
		return nil, nil
	}
	key := f.sessionKey(platform, channelID, threadID, userID)
	if id, ok := f.activeBy[key]; ok {
		return []store.Session{{
			ID:             1,
			AgentSessionID: id,
			Active:         true,
			Platform:       platform,
			ChannelID:      channelID,
			ThreadID:       threadID,
			UserID:         userID,
			Title:          f.titles[id],
		}}, nil
	}
	return nil, nil
}

func (f *fakeSessionRepo) ThreadChannel(_ context.Context, platform, threadID string) (string, error) {
	if f.activeBy == nil {
		return "", nil
	}
	for key := range f.activeBy {
		parts := strings.SplitN(key, ":", 4)
		if len(parts) == 4 && parts[0] == platform && parts[2] == threadID {
			return parts[1], nil
		}
	}
	return "", nil
}

func (f *fakeSessionRepo) Delete(_ context.Context, id int64) error {
	f.deletes = append(f.deletes, id)
	return nil
}

func (f *fakeSessionRepo) MarkParked(_ context.Context, platform, channelID, threadID, userID, reason string) error {
	key := f.sessionKey(platform, channelID, threadID, userID)
	if f.activeBy[key] == "" && f.activeID == "" {
		return store.ErrNotFound
	}
	if f.parked == nil {
		f.parked = make(map[string]parkMark)
	}
	f.parked[key] = parkMark{reason: reason}
	return nil
}

func (f *fakeSessionRepo) ParkState(_ context.Context, platform, channelID, threadID, userID string) (bool, string, error) {
	if f.parked == nil {
		return false, "", nil
	}
	mark, ok := f.parked[f.sessionKey(platform, channelID, threadID, userID)]
	if !ok {
		return false, "", nil
	}
	return true, mark.reason, nil
}

func (f *fakeSessionRepo) SetModel(_ context.Context, platform, channelID, threadID, userID, model string) error {
	id := f.activeID
	if f.activeBy != nil {
		var ok bool
		if id, ok = f.activeBy[f.sessionKey(platform, channelID, threadID, userID)]; !ok {
			return store.ErrNotFound
		}
	}
	if id == "" {
		return store.ErrNotFound
	}
	if f.models == nil {
		f.models = make(map[string]string)
	}
	f.models[id] = model
	return nil
}

func (f *fakeSessionRepo) ActiveModel(_ context.Context, platform, channelID, threadID, userID string) (string, error) {
	id := f.activeID
	if f.activeBy != nil {
		var ok bool
		id, ok = f.activeBy[f.sessionKey(platform, channelID, threadID, userID)]
		if !ok || id == "" {
			return "", nil
		}
	}
	if id == "" {
		return "", nil
	}
	return f.models[id], nil
}

type fakeInstance struct {
	client  relay.Client
	pid     int
	workdir string
}

func (f *fakeInstance) Client() relay.Client { return f.client }
func (f *fakeInstance) End()                 {}
func (f *fakeInstance) PID() int             { return f.pid }
func (f *fakeInstance) Workdir() string      { return f.workdir }

type fakeInstanceProvider struct {
	client  relay.Client
	err     error
	calls   int
	stopped string
	pidSeq  int
}

func (p *fakeInstanceProvider) Instance(_ context.Context, workdir string) (AgentInstance, error) {
	p.calls++
	if p.err != nil {
		return nil, p.err
	}
	p.pidSeq++
	return &fakeInstance{client: p.client, workdir: workdir, pid: p.pidSeq}, nil
}

func (p *fakeInstanceProvider) ForceStop(workdir string) {
	p.stopped = workdir
}

func newTestRouterWithAccess() (*Router, *fakeRelayClient, *fakeReplyCtx, *fakeOverrideRepo) {
	client := &fakeRelayClient{sessionID: "sess-new"}
	overrideRepo := newFakeOverrideRepo()
	st := &fakeStore{
		sessionRepo:  &fakeSessionRepo{},
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrideRepo,
		scheduleRepo: &fakeScheduleRepo{},
	}
	provider := &fakeInstanceProvider{client: client}
	r := NewWithAllowlists(provider, st, "/default-workdir", "", []string{"user1", "user2", "alice", "bob", "admin1", "admin"}, []string{"user1", "user2", "alice", "bob", "admin1", "admin"}, testRouterConfig())
	reply := &fakeReplyCtx{}
	return r, client, reply, overrideRepo
}

func newTestRouter() (*Router, *fakeRelayClient, *fakeReplyCtx) {
	r, client, reply, _ := newTestRouterWithAccess()
	return r, client, reply
}

func msg(text string, reply *fakeReplyCtx) channel.IncomingMessage {
	return channel.IncomingMessage{
		Platform:  "telegram",
		ChannelID: "chat1",
		UserID:    "user1",
		Text:      text,
		IsMention: true,
		ReplyCtx:  reply,
	}
}

func msgFrom(userID, text string, reply *fakeReplyCtx) channel.IncomingMessage {
	return channel.IncomingMessage{
		Platform:  "telegram",
		ChannelID: "chat1",
		UserID:    userID,
		Text:      text,
		IsMention: true,
		ReplyCtx:  reply,
	}
}

func msgIn(channelID, text string, reply *fakeReplyCtx) channel.IncomingMessage {
	return channel.IncomingMessage{
		Platform:  "telegram",
		ChannelID: channelID,
		UserID:    "user1",
		Text:      text,
		IsMention: true,
		ReplyCtx:  reply,
	}
}

func TestRoutePassthrough(t *testing.T) {
	r, client, reply := newTestRouter()
	err := r.Route(context.Background(), msg("hello world", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if client.lastMsg != "hello world" {
		t.Fatalf("expected passthrough 'hello world', got %q", client.lastMsg)
	}
}

func TestRouteDropsMessageWhenContextCanceled(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := r.Route(ctx, msg("hello world", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) != 0 {
		t.Fatalf("expected no reply, got %d sends", len(reply.sends))
	}
	if client.lastMsg != "" {
		t.Fatalf("expected no dispatch, got %q", client.lastMsg)
	}
}

func TestRouteDropsOwnedThreadMessageWhenContextCanceled(t *testing.T) {
	r, client := newThreadTestRouter()
	reply := &fakeReplyCtx{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	threadMsg := ownedThreadMsg("thread-canceled", "hello world", reply)
	err := r.Route(ctx, threadMsg)
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) != 0 {
		t.Fatalf("expected no reply, got %d sends", len(reply.sends))
	}
	if client.lastMsg != "" {
		t.Fatalf("expected no dispatch, got %q", client.lastMsg)
	}
	if len(threadConfigsOf(r).configs) != 0 {
		t.Fatalf("thread config materialized with canceled context: %d configs", len(threadConfigsOf(r).configs))
	}
}

func TestPassthroughQueuedDropsCanceledContext(t *testing.T) {
	r, client, _ := newTestRouter()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	qmsg := queuedMessage{ctx: ctx, msg: msg("hello queued", &fakeReplyCtx{})}
	if r.passthroughQueued(qmsg) != queuedDropped {
		t.Fatal("passthroughQueued with canceled ctx must report a dropped message")
	}
	if client.lastMsg != "" {
		t.Fatalf("expected no dispatch, got %q", client.lastMsg)
	}
}

func TestExecutePassthroughDropsCanceledContext(t *testing.T) {
	r, client, reply := newTestRouter()
	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	taskCtx, cancel := context.WithCancel(context.Background())
	if !r.responses.acquire(key, cancel) {
		t.Fatal("acquire failed before guard test")
	}
	cancel() // cancel after acquire to simulate shutdown-during-acquire
	err := r.executePassthrough(taskCtx, cancel, key, msg("hello", reply))
	if !errors.Is(err, errPassthroughCanceled) {
		t.Fatalf("executePassthrough err = %v, want errPassthroughCanceled", err)
	}
	if !r.responses.acquire(key, cancel) {
		t.Fatal("slot was not released by the canceled-context guard")
	}
	if len(reply.sends) != 0 {
		t.Fatalf("expected no reply, got %d sends", len(reply.sends))
	}
	if client.lastMsg != "" {
		t.Fatalf("expected no dispatch, got %q", client.lastMsg)
	}
}

func TestExecutePassthroughCanceledAfterAcquireRedispatchesQueued(t *testing.T) {
	r, client, reply := newTestRouter()
	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	taskCtx, cancel := context.WithCancel(context.Background())
	if !r.responses.acquire(key, cancel) {
		t.Fatal("acquire failed before guard test")
	}
	// A second request enqueues while the slot is still active (the race
	// window between acquire and the cancellation guard). Its context is
	// still valid, so it must be redispatched.
	queuedReply := &fakeReplyCtx{}
	queuedCtx, queuedCancel := context.WithCancel(context.Background())
	defer queuedCancel()
	if _, ok := r.responses.enqueue(key, queuedCtx, msg("second message", queuedReply)); !ok {
		t.Fatal("enqueue failed while slot was active")
	}

	cancel() // cancel after acquire to simulate shutdown-during-acquire
	err := r.executePassthrough(taskCtx, cancel, key, msg("first message", reply))
	if !errors.Is(err, errPassthroughCanceled) {
		t.Fatalf("executePassthrough err = %v, want errPassthroughCanceled", err)
	}

	if depth := r.responses.queueDepth(key); depth != 0 {
		t.Fatalf("queue depth = %d, want 0 (must not stay stranded)", depth)
	}
	if len(reply.sends) != 0 {
		t.Fatalf("dropped message produced a reply: %v", reply.sends)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if client.lastMsg != "second message" {
		t.Fatalf("queued message was not redispatched, lastMsg = %q", client.lastMsg)
	}
}

func TestExecutePassthroughCanceledAfterAcquireDiscardsCanceledQueue(t *testing.T) {
	r, client, reply := newTestRouter()
	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	taskCtx, cancel := context.WithCancel(context.Background())
	if !r.responses.acquire(key, cancel) {
		t.Fatal("acquire failed before guard test")
	}
	queuedCtx, queuedCancel := context.WithCancel(context.Background())
	queuedCancel()
	if _, ok := r.responses.enqueue(key, queuedCtx, msg("second message", &fakeReplyCtx{})); !ok {
		t.Fatal("enqueue failed while slot was active")
	}

	cancel() // cancel after acquire to simulate shutdown-during-acquire
	err := r.executePassthrough(taskCtx, cancel, key, msg("first message", reply))
	if !errors.Is(err, errPassthroughCanceled) {
		t.Fatalf("executePassthrough err = %v, want errPassthroughCanceled", err)
	}

	if depth := r.responses.queueDepth(key); depth != 0 {
		t.Fatalf("queue depth = %d, want 0 (must not stay stranded)", depth)
	}
	if !r.responses.acquire(key, cancel) {
		t.Fatal("slot was not released by the canceled-context guard")
	}
	if len(reply.sends) != 0 {
		t.Fatalf("dropped message produced a reply: %v", reply.sends)
	}
	if client.lastMsg != "" {
		t.Fatalf("canceled queued message was dispatched, lastMsg = %q", client.lastMsg)
	}
}

// raceCancelCtx simulates the shutdown race where cancellation lands between
// passthroughQueued's pre-check and executePassthrough's defense-in-depth
// guard: the first Err() call reports not canceled (so the message passes the
// pre-check) and every call after reports canceled (so the guard fires), with
// Done() already closed so the derived task context is canceled immediately.
type raceCancelCtx struct {
	context.Context
	mu      sync.Mutex
	checked bool
}

func (c *raceCancelCtx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.checked {
		return context.Canceled
	}
	c.checked = true
	return nil
}

func (c *raceCancelCtx) Done() <-chan struct{} {
	return closedDone
}

var closedDone = func() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

func TestPassthroughQueuedCanceledAfterAcquireNotReportedAsDispatched(t *testing.T) {
	r, client, _ := newTestRouter()
	qmsg := queuedMessage{ctx: &raceCancelCtx{Context: context.Background()}, msg: msg("hello queued", &fakeReplyCtx{})}
	if r.passthroughQueued(qmsg) != queuedDropped {
		t.Fatal("passthroughQueued must report canceled drop as not dispatched")
	}
	// The guard releases the slot even though acquire had succeeded.
	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	if !r.responses.acquire(key, func() {}) {
		t.Fatal("slot was not released after the canceled drop")
	}
	if client.lastMsg != "" {
		t.Fatalf("expected no dispatch, got %q", client.lastMsg)
	}
}

func TestDispatchQueuedContinuesAfterCanceledDrop(t *testing.T) {
	r, client, _ := newTestRouter()
	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	canceledReply := &fakeReplyCtx{}
	queuedReply := &fakeReplyCtx{}
	r.responses.acquire(key, func() {})
	r.responses.enqueue(key, &raceCancelCtx{Context: context.Background()}, msg("canceled first", canceledReply))
	r.responses.enqueue(key, context.Background(), msg("survives second", queuedReply))
	r.responses.release(key)
	r.dispatchQueued(key)

	if depth := r.responses.queueDepth(key); depth != 0 {
		t.Fatalf("queue depth = %d, want 0 (no stranded FIFO suffix)", depth)
	}
	if len(canceledReply.sends) != 0 {
		t.Fatalf("canceled drop produced a reply: %v", canceledReply.sends)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if client.lastMsg != "survives second" {
		t.Fatalf("remaining FIFO entry was not dispatched, lastMsg = %q", client.lastMsg)
	}
}

func TestDispatchQueuedKeepsMessageQueuedWhileSlotIsBusy(t *testing.T) {
	r, client, _ := newTestRouter()
	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	r.responses.acquire(key, func() {})
	r.responses.enqueue(key, context.Background(), msg("waits for the slot", &fakeReplyCtx{}))

	r.dispatchQueued(key)

	if depth := r.responses.queueDepth(key); depth != 1 {
		t.Fatalf("queue depth = %d, want 1 (message must stay queued)", depth)
	}
	if client.lastMsg != "" {
		t.Fatalf("expected no dispatch while the slot is busy, got %q", client.lastMsg)
	}
}

func TestRoutePassthroughCommand(t *testing.T) {
	r, client, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/plan build a thing", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if client.lastCmd != "/plan build a thing" {
		t.Fatalf("expected command passthrough, got %q", client.lastCmd)
	}
}

func TestRouteHelp(t *testing.T) {
	r, _, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/help", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected help response")
	}
	if !strings.Contains(reply.sends[0], "/help") {
		t.Fatalf("unexpected help: %q", reply.sends[0])
	}
}

func TestRouteLegacyPrefixPassthroughToAgent(t *testing.T) {
	for _, input := range []string{"/occa:foo", "/occa_help", "/occa:model openai/gpt-4o"} {
		t.Run(input, func(t *testing.T) {
			r, client, reply := newTestRouter()
			err := r.Route(context.Background(), msg(input, reply))
			if err != nil {
				t.Fatalf("Route: %v", err)
			}
			waitForDispatch(t, client)
			waitForResponse(t, r)
			if client.lastCmd != input {
				t.Fatalf("expected legacy prefix %q to pass through to agent, got %q", input, client.lastCmd)
			}
		})
	}
}

func TestHelpListsAgentCommands(t *testing.T) {
	r, client, reply := newTestRouter()
	client.commands = []relay.CommandInfo{
		{Name: "plan", Description: "Create a plan", Source: "command"},
	}
	err := r.Route(context.Background(), msg("/help", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected help response")
	}
	if !strings.Contains(reply.sends[0], "Agent commands:") {
		t.Fatalf("expected agent commands section, got: %q", reply.sends[0])
	}
	if !strings.Contains(reply.sends[0], "/plan — Create a plan") {
		t.Fatalf("expected plan command listed, got: %q", reply.sends[0])
	}
}

func TestHelpOmitsAgentCommandsOnError(t *testing.T) {
	r, client, reply := newTestRouter()
	client.commandsErr = errors.New("agent unreachable")
	err := r.Route(context.Background(), msg("/help", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected help response")
	}
	if strings.Contains(reply.sends[0], "Agent commands:") {
		t.Fatalf("expected no agent commands section on error, got: %q", reply.sends[0])
	}
	if !strings.Contains(reply.sends[0], "/help") {
		t.Fatalf("expected base help text still present, got: %q", reply.sends[0])
	}
}

func TestHelpOmitsAgentCommandsWhenEmpty(t *testing.T) {
	r, client, reply := newTestRouter()
	client.commands = nil
	err := r.Route(context.Background(), msg("/help", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected help response")
	}
	if strings.Contains(reply.sends[0], "Agent commands:") {
		t.Fatalf("expected no agent commands section when empty, got: %q", reply.sends[0])
	}
}

func TestMenuCommandsCoversRegisteredCommands(t *testing.T) {
	r, _, _ := newTestRouter()
	menu := r.MenuCommands()
	if len(menu) != len(r.commands) {
		t.Fatalf("MenuCommands has %d entries, registered commands has %d", len(menu), len(r.commands))
	}
	for _, m := range menu {
		if _, ok := r.commands[m.Alias]; !ok {
			t.Fatalf("alias %q has no matching registered command", m.Alias)
		}
	}
}

func TestRouteUnknownCommandPassthrough(t *testing.T) {
	r, client, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/xyz arg1", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if client.lastCmd != "/xyz arg1" {
		t.Fatalf("expected unknown command passthrough to agent, got %q", client.lastCmd)
	}
}

func TestRouteStatus(t *testing.T) {
	r, _, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/status", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected status response")
	}
	if !strings.Contains(reply.sends[0], "Agent") {
		t.Fatalf("unexpected status: %q", reply.sends[0])
	}
}

func TestRouteReset(t *testing.T) {
	r, _, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/reset", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected reset response")
	}
	if !strings.Contains(reply.sends[0], "reset") {
		t.Fatalf("unexpected reset: %q", reply.sends[0])
	}
}

func TestRouteSessionListRetired(t *testing.T) {
	r, _, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/session list", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected session response")
	}
	if !strings.Contains(reply.sends[0], "Usage: /session") {
		t.Fatalf("expected usage text on retired /session list, got %q", reply.sends[0])
	}
}

func TestFirstMessageTitleCapture(t *testing.T) {
	r, client, reply := newTestRouter()

	longMsg := "  Fix bug in   authentication logic\nand clean up session handling  "
	err := r.Route(context.Background(), msg(longMsg, reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)

	sessions, err := r.store.SessionRepo().List(context.Background(), "telegram", "chat1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("expected 1 session, got %d", len(sessions))
	}
	expectedTitle := "Fix bug in authentication logic and clean up session handlin…"
	if sessions[0].Title != expectedTitle {
		t.Fatalf("title = %q, want %q", sessions[0].Title, expectedTitle)
	}

	err = r.Route(context.Background(), msg("second message should be ignored for title", reply))
	if err != nil {
		t.Fatalf("Route second: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)

	sessions, err = r.store.SessionRepo().List(context.Background(), "telegram", "chat1")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if sessions[0].Title != expectedTitle {
		t.Fatalf("title after second message = %q, want unchanged %q", sessions[0].Title, expectedTitle)
	}

	err = r.Route(context.Background(), msg("/session new", reply))
	if err != nil {
		t.Fatalf("Route /session new: %v", err)
	}
	sessions, err = r.store.SessionRepo().List(context.Background(), "telegram", "chat1")
	if err != nil {
		t.Fatalf("List after new: %v", err)
	}
	for _, s := range sessions {
		if s.Active && s.Title != "" {
			t.Fatalf("new session should not have title stamped, got %q", s.Title)
		}
	}
}

func TestSessionPickerTitles(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	_ = r.store.SessionRepo().SetActive(ctx, "telegram", "chat1", "", "user1", "sess-1", 100)
	sessions, _ := r.store.SessionRepo().List(ctx, "telegram", "chat1")
	if len(sessions) > 0 {
		_ = r.store.SessionRepo().SetTitle(ctx, sessions[0].ID, "Title One")
	}

	err := r.Route(ctx, msg("/session", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected session response")
	}
	out := reply.sends[len(reply.sends)-1]
	if !strings.Contains(out, "Title One") {
		t.Fatalf("expected title in picker output, got: %q", out)
	}
}

func TestStatusContextMeter(t *testing.T) {
	t.Run("renders model, cumulative input, context meter, and source freshness", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost:  0.05,
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o", Variant: "max"},
			Tokens: relay.SessionTokens{
				Input:     12000,
				CacheRead: 19400000,
			},
			ContextTokens:    23400,
			ContextSource:    relay.ContextSourceMessageTail,
			ContextUpdatedAt: time.Now().Add(-8 * time.Second),
		}
		client.providers = relay.Providers{All: []relay.Provider{
			{ID: "openai", Models: map[string]json.RawMessage{
				"gpt-4o": json.RawMessage(`{"limit":{"context":131000}}`),
			}},
		}}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Model: openai/gpt-4o@max") {
			t.Fatalf("expected model line with variant, got: %q", out)
		}
		if !strings.Contains(out, "Context: 23.4k / 131.0k (17.9%)") {
			t.Fatalf("expected real context meter from current-window tokens, got: %q", out)
		}
		if !strings.Contains(out, "Context source: last message-tail usage · updated 8s ago") {
			t.Fatalf("expected context source line with freshness, got: %q", out)
		}
		if strings.Contains(out, "9.2%") {
			t.Fatalf("cumulative input leaked into the percentage, got: %q", out)
		}
		if !strings.Contains(out, "Input: 12.0k tokens (cumulative) · cache read: 19.4M · cost: $0.05") {
			t.Fatalf("cumulative line must stay unchanged, got: %q", out)
		}
		// Current-window occupancy renders before cumulative accounting.
		if ctxIdx := strings.Index(out, "Context:"); ctxIdx < 0 || strings.Index(out, "Input:") < ctxIdx {
			t.Fatalf("expected Context lines before the cumulative Input line, got: %q", out)
		}
		// The status payload remains below the strictest platform limit.
		if len(out) >= 2000 {
			t.Fatalf("status output too long for chat rendering limits: %d chars", len(out))
		}
	})

	t.Run("context meter omitted when model limit unavailable", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost:  0.05,
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o", Variant: "max"},
			Tokens: relay.SessionTokens{
				Input:     12000,
				CacheRead: 19400000,
			},
			ContextTokens:    23400,
			ContextSource:    relay.ContextSourceMessageTail,
			ContextUpdatedAt: time.Now().Add(-8 * time.Second),
		}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Input: 12.0k tokens (cumulative) · cache read: 19.4M · cost: $0.05") {
			t.Fatalf("cumulative line must stay, got: %q", out)
		}
		if strings.Contains(out, "Context:") {
			t.Fatalf("expected no Context line when the model limit is unknown, got: %q", out)
		}
	})

	t.Run("missing current-window data renders unavailable", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost:  0.05,
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o", Variant: "max"},
			Tokens: relay.SessionTokens{
				Input:     12000,
				CacheRead: 19400000,
			},
		}
		client.providers = relay.Providers{All: []relay.Provider{
			{ID: "openai", Models: map[string]json.RawMessage{
				"gpt-4o": json.RawMessage(`{"limit":{"context":131000}}`),
			}},
		}}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Context: unavailable (agent did not expose current-window usage)") {
			t.Fatalf("expected unavailable context line when the current-window value is missing, got: %q", out)
		}
		if strings.Contains(out, "Context: 2") || strings.Contains(out, "updated ") {
			t.Fatalf("missing data must not render a meter or freshness, got: %q", out)
		}
		if !strings.Contains(out, "Input: 12.0k tokens (cumulative) · cache read: 19.4M · cost: $0.05") {
			t.Fatalf("cumulative line must stay, got: %q", out)
		}
	})

	t.Run("unverified source with tokens renders unavailable", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost:  0.05,
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o", Variant: "max"},
			Tokens: relay.SessionTokens{
				Input: 12000,
			},
			ContextTokens: 23400,
		}
		client.providers = relay.Providers{All: []relay.Provider{
			{ID: "openai", Models: map[string]json.RawMessage{
				"gpt-4o": json.RawMessage(`{"limit":{"context":131000}}`),
			}},
		}}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Context: unavailable (agent did not expose current-window usage)") {
			t.Fatalf("tokens without a verified source must render unavailable, got: %q", out)
		}
		if strings.Contains(out, "17.9%") || strings.Contains(out, "Context: 23.4k") {
			t.Fatalf("unverified tokens must not render as a live percentage, got: %q", out)
		}
	})

	t.Run("stale current-window data renders unavailable, never live", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost:  0.05,
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o", Variant: "max"},
			Tokens: relay.SessionTokens{
				Input:     12000,
				CacheRead: 19400000,
			},
			ContextTokens:    23400,
			ContextSource:    relay.ContextSourceMessageTail,
			ContextUpdatedAt: time.Now().Add(-1 * time.Hour),
		}
		client.providers = relay.Providers{All: []relay.Provider{
			{ID: "openai", Models: map[string]json.RawMessage{
				"gpt-4o": json.RawMessage(`{"limit":{"context":131000}}`),
			}},
		}}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Context: unavailable (agent did not expose current-window usage)") {
			t.Fatalf("stale current-window data must render unavailable, got: %q", out)
		}
		if strings.Contains(out, "Context: 23.4k") || strings.Contains(out, "17.9%") || strings.Contains(out, "updated ") {
			t.Fatalf("stale data must not be presented as live, got: %q", out)
		}
	})

	t.Run("model line without variant", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost:  0.05,
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o"},
			Tokens: relay.SessionTokens{
				Input: 12000,
			},
		}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Model: openai/gpt-4o") {
			t.Fatalf("expected model line without variant, got: %q", out)
		}
		if strings.Contains(out, "Model: openai/gpt-4o@") {
			t.Fatalf("expected no @variant when empty, got: %q", out)
		}
	})

	t.Run("model line omitted and no cache read when unavailable", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfo = &relay.SessionInfo{
			Cost: 0.05,
			Tokens: relay.SessionTokens{
				Input: 12000,
			},
		}

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if !strings.Contains(out, "Input: 12.0k tokens (cumulative) · cost: $0.05") {
			t.Fatalf("unexpected status output: %q", out)
		}
		if strings.Contains(out, "Model:") {
			t.Fatalf("expected no model line when none active, got: %q", out)
		}
		if strings.Contains(out, "cache read:") {
			t.Fatalf("expected cache read omitted when unavailable, got: %q", out)
		}
		// An empty SessionInfo has no verified current-window source, so the
		// Context line must say unavailable rather than vanish.
		if !strings.Contains(out, "Context: unavailable (agent did not expose current-window usage)") {
			t.Fatalf("expected unavailable context line when no source is exposed, got: %q", out)
		}
	})

	t.Run("with GetSession error", func(t *testing.T) {
		r, client, reply := newTestRouter()
		client.sessionInfoErr = errors.New("agent error")

		err := r.Route(context.Background(), msg("/status", reply))
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if len(reply.sends) == 0 {
			t.Fatal("expected status response")
		}
		out := reply.sends[0]
		if strings.Contains(out, "Input:") || strings.Contains(out, "Model:") {
			t.Fatalf("expected context and model lines omitted on error, got: %q", out)
		}
		if !strings.Contains(out, "Agent connected") {
			t.Fatalf("expected status to succeed without context lines, got: %q", out)
		}
	})
}

func TestAccessDeniedForUnknownUser(t *testing.T) {
	r, client, reply, _ := newTestRouterWithAccess()
	err := r.Route(context.Background(), msgFrom("stranger", "hello", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if client.lastMsg != "" {
		t.Fatal("message should not reach the agent for denied user")
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Access denied") {
		t.Fatalf("expected access denied, got: %v", reply.sends)
	}
}

func TestIngressAuthorizationMatrix(t *testing.T) {
	sendMatrix := []struct {
		name   string
		userID string
		denied bool
	}{
		{name: "unknown", userID: "stranger", denied: true},
		{name: "listed", userID: "user1"},
	}
	actions := []struct {
		name     string
		text     string
		callback bool
	}{
		{name: "ordinary", text: "hello"},
		{name: "command", text: "/help"},
		{name: "permission callback", callback: true, text: "permission:req-1:once"},
	}

	for _, sender := range sendMatrix {
		for _, action := range actions {
			t.Run(sender.name+"/"+action.name, func(t *testing.T) {
				r, client, reply, _ := newTestRouterWithAccess()
				provider := r.instances.(*fakeInstanceProvider)
				userID := sender.userID
				if !sender.denied {
					userID = "user1"
				}

				m := channel.IncomingMessage{
					Platform:     "telegram",
					ChannelID:    "chat1",
					UserID:       userID,
					Text:         action.text,
					IsMention:    true,
					IsCallback:   action.callback,
					CallbackData: action.text,
					ReplyCtx:     reply,
				}

				if err := r.Route(context.Background(), m); err != nil {
					t.Fatalf("Route: %v", err)
				}
				if action.name == "ordinary" && !sender.denied {
					waitForDispatch(t, client)
					waitForResponse(t, r)
				}

				if sender.denied {
					if len(reply.sends) != 1 || reply.sends[0] != accessDeniedMessage {
						t.Fatalf("denied response = %v, want exactly %q", reply.sends, accessDeniedMessage)
					}
					if provider.calls != 0 {
						t.Fatalf("instance provider calls = %d, want 0", provider.calls)
					}
					if client.lastMsg != "" || client.lastCmd != "" {
						t.Fatalf("denied request reached client: message=%q command=%q", client.lastMsg, client.lastCmd)
					}
					return
				}

				if len(reply.sends) > 0 && reply.sends[0] == accessDeniedMessage {
					t.Fatalf("authorized request was denied: %v", reply.sends)
				}
				switch action.name {
				case "ordinary":
					if client.lastMsg != "hello" {
						t.Fatalf("ordinary message = %q, want hello", client.lastMsg)
					}
				case "command":
					if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "/help") {
						t.Fatalf("command response = %v", reply.sends)
					}
				case "permission callback":
					if provider.calls != 0 {
						t.Fatalf("callback instance provider calls = %d, want 0", provider.calls)
					}
				}
			})
		}
	}
}

func TestAllowlistGrantsAnyChannel(t *testing.T) {
	r, client, reply, _ := newTestRouterWithAccess()
	for _, channelID := range []string{"chat1", "brand-new-channel"} {
		reply.sends = nil
		m := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: channelID,
			UserID:    "user1",
			Text:      "hello",
			IsMention: true,
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), m); err != nil {
			t.Fatalf("Route %s: %v", channelID, err)
		}
		waitForDispatch(t, client)
		waitForResponse(t, r)
		if client.lastMsg != "hello" {
			t.Fatalf("channel %s: message = %q, want hello", channelID, client.lastMsg)
		}
	}
}

func TestAllowlistRejectsOtherPlatform(t *testing.T) {
	r, client, reply, _ := newTestRouterWithAccess()
	r.discordSenders = nil
	m := channel.IncomingMessage{
		Platform:  "discord",
		ChannelID: "chat1",
		UserID:    "user1",
		Text:      "hello",
		IsMention: true,
		ReplyCtx:  reply,
	}
	if err := r.Route(context.Background(), m); err != nil {
		t.Fatalf("Route: %v", err)
	}
	if client.lastMsg != "" || client.lastCmd != "" {
		t.Fatalf("cross-platform request reached client: message=%q command=%q", client.lastMsg, client.lastCmd)
	}
	if len(reply.sends) != 1 || reply.sends[0] != accessDeniedMessage {
		t.Fatalf("denied response = %v, want exactly %q", reply.sends, accessDeniedMessage)
	}
}

func TestEnvAliasGrantsAnyPlatform(t *testing.T) {
	client := &fakeRelayClient{sessionID: "sess-new"}
	st := &fakeStore{
		sessionRepo:  &fakeSessionRepo{},
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: newFakeOverrideRepo(),
		scheduleRepo: &fakeScheduleRepo{},
	}
	provider := &fakeInstanceProvider{client: client}
	r := New(provider, st, "/default-workdir", "owner1", testRouterConfig())
	for _, platform := range []string{"telegram", "discord"} {
		reply := &fakeReplyCtx{}
		m := channel.IncomingMessage{
			Platform:  platform,
			ChannelID: "chat1",
			UserID:    "owner1",
			Text:      "hello",
			IsMention: true,
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), m); err != nil {
			t.Fatalf("Route %s: %v", platform, err)
		}
		waitForDispatch(t, client)
		waitForResponse(t, r)
		if client.lastMsg != "hello" {
			t.Fatalf("platform %s: message = %q, want hello", platform, client.lastMsg)
		}
	}
}

func TestDirSetAndView(t *testing.T) {
	r, _, reply := newTestRouter()
	dir := t.TempDir()

	if err := r.Route(context.Background(), msg("/dir "+dir, reply)); err != nil {
		t.Fatalf("Route dir set: %v", err)
	}
	if !strings.Contains(reply.sends[0], "✅ Workdir set") {
		t.Fatalf("expected workdir set confirmation, got %q", reply.sends[0])
	}

	reply2 := &fakeReplyCtx{}
	if err := r.Route(context.Background(), msg("/dir", reply2)); err != nil {
		t.Fatalf("Route dir view: %v", err)
	}
	if !strings.Contains(reply2.sends[0], dir) || !strings.Contains(reply2.sends[0], "(exists)") {
		t.Fatalf("expected view to show %q (exists), got %q", dir, reply2.sends[0])
	}
}

// fakeChatCommandSetter is a ReplyContext that also implements
// channel.ChatCommandSetter, so setDir's type-assertion succeeds and its
// best-effort update path can be exercised and observed.
type fakeChatCommandSetter struct {
	*fakeReplyCtx
	commands []channel.MenuCommand
	done     chan struct{}
}

func (f *fakeChatCommandSetter) SetChatCommands(commands []channel.MenuCommand) error {
	f.commands = commands
	close(f.done)
	return nil
}

func TestDirChangeUpdatesChatCommands(t *testing.T) {
	r, client, reply := newTestRouter()
	client.commands = []relay.CommandInfo{{Name: "plan", Description: "Create a plan"}}
	setter := &fakeChatCommandSetter{fakeReplyCtx: reply, done: make(chan struct{})}

	m := channel.IncomingMessage{
		Platform:  "telegram",
		ChannelID: "chat1",
		UserID:    "user1",
		Text:      "/dir " + t.TempDir(),
		IsMention: true,
		ReplyCtx:  setter,
	}

	if err := r.Route(context.Background(), m); err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !strings.Contains(reply.sends[0], "✅ Workdir set") {
		t.Fatalf("expected workdir set confirmation, got %q", reply.sends[0])
	}

	select {
	case <-setter.done:
	case <-time.After(time.Second):
		t.Fatal("SetChatCommands was not called")
	}

	var hasHelpAlias, hasAgentCommand bool
	for _, c := range setter.commands {
		if c.Alias == "help" {
			hasHelpAlias = true
		}
		if c.Alias == "plan" && c.Description == "Create a plan" {
			hasAgentCommand = true
		}
	}
	if !hasHelpAlias {
		t.Fatalf("expected help in the union, got %+v", setter.commands)
	}
	if !hasAgentCommand {
		t.Fatalf("expected the agent's plan command in the union, got %+v", setter.commands)
	}
}

func TestDirChangeSkipsCommandUpdateWhenUnsupported(t *testing.T) {
	// newTestRouter's plain *fakeReplyCtx does not implement
	// channel.ChatCommandSetter — setDir must behave exactly as before.
	r, _, reply := newTestRouter()
	if err := r.Route(context.Background(), msg("/dir "+t.TempDir(), reply)); err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !strings.Contains(reply.sends[0], "✅ Workdir set") {
		t.Fatalf("expected workdir set confirmation, got %q", reply.sends[0])
	}
}

func TestDirSetInvalid(t *testing.T) {
	r, _, reply := newTestRouter()
	if err := r.Route(context.Background(), msg("/dir /nonexistent/path/xyz123", reply)); err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !strings.Contains(reply.sends[0], "Directory not found") {
		t.Fatalf("expected not-found error, got %q", reply.sends[0])
	}
}

func TestDirSetNotADirectory(t *testing.T) {
	r, _, reply := newTestRouter()
	file := filepath.Join(t.TempDir(), "afile.txt")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := r.Route(context.Background(), msg("/dir "+file, reply)); err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !strings.Contains(reply.sends[0], "Not a directory") {
		t.Fatalf("expected not-a-directory error, got %q", reply.sends[0])
	}
}

func TestDirThreadIsolation(t *testing.T) {
	r, _, _ := newTestRouter()
	st := r.store.(*fakeStore)
	dir := t.TempDir()

	// Access control has no thread-inherits-parent fallback — an admin needs their own
	// override row scoped to the thread's own channel_id.
	st.overrideRepo.overrides["telegram:thread1:user1"] = &store.UserOverride{ChannelID: "thread1", Platform: "telegram", UserID: "user1"}

	reply := &fakeReplyCtx{}
	if err := r.Route(context.Background(), msgIn("thread1", "/dir "+dir, reply)); err != nil {
		t.Fatalf("Route thread dir: %v", err)
	}

	threadCh := st.channelRepo.channels["telegram:thread1"]
	if threadCh == nil || threadCh.Workdir != dir {
		t.Fatalf("thread workdir = %+v, want %q", threadCh, dir)
	}
	if parent := st.channelRepo.channels["telegram:chat1"]; parent != nil && parent.Workdir != "" {
		t.Fatalf("parent workdir should stay empty, got %q", parent.Workdir)
	}
}

func TestDirChangeResetsSession(t *testing.T) {
	r, _, _ := newTestRouter()
	st := r.store.(*fakeStore)
	st.sessionRepo.activeID = "sess-old"
	dir := t.TempDir()

	reply := &fakeReplyCtx{}
	if err := r.Route(context.Background(), msg("/dir "+dir, reply)); err != nil {
		t.Fatalf("Route: %v", err)
	}
	if st.sessionRepo.activeID != "" {
		t.Fatalf("expected active session cleared after workdir change, got %q", st.sessionRepo.activeID)
	}
}

func TestPerPlatformScoping(t *testing.T) {
	r, client, reply, _ := newTestRouterWithAccess()
	r.telegramSenders = []string{"user1"}
	r.discordSenders = nil

	msgDiscordSameID := channel.IncomingMessage{
		Platform:  "discord",
		ChannelID: "chat1",
		UserID:    "user1",
		Text:      "hello",
		IsMention: true,
		ReplyCtx:  reply,
	}
	err := r.Route(context.Background(), msgDiscordSameID)
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if client.lastMsg != "" {
		t.Fatal("user allowed on telegram:chat1 should be denied on discord:chat1 despite same channel_id")
	}
}

func TestEnvAliasFirstMessage(t *testing.T) {
	client := &fakeRelayClient{sessionID: "sess-new"}
	overrideRepo := newFakeOverrideRepo()
	st := &fakeStore{
		sessionRepo:  &fakeSessionRepo{},
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrideRepo,
		scheduleRepo: &fakeScheduleRepo{},
	}
	provider := &fakeInstanceProvider{client: client}
	r := New(provider, st, "/default-workdir", "admin123", testRouterConfig())
	reply := &fakeReplyCtx{}

	err := r.Route(context.Background(), msgFrom("admin123", "hello admin", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if client.lastMsg != "hello admin" {
		t.Fatalf("expected passthrough for env alias, got %q", client.lastMsg)
	}

	o, err := overrideRepo.Get(context.Background(), "telegram", "chat1", "admin123")
	if err != nil {
		t.Fatalf("Get override: %v", err)
	}
	if o != nil {
		t.Fatalf("env alias must not write an override row, got %+v", o)
	}
}

func TestEnvAliasStaysAuthorizedAcrossMessages(t *testing.T) {
	client := &fakeRelayClient{sessionID: "sess-new"}
	overrideRepo := newFakeOverrideRepo()
	st := &fakeStore{
		sessionRepo:  &fakeSessionRepo{},
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrideRepo,
		scheduleRepo: &fakeScheduleRepo{},
	}
	provider := &fakeInstanceProvider{client: client}
	r := New(provider, st, "/default-workdir", "admin123", testRouterConfig())
	reply := &fakeReplyCtx{}

	for i := range 3 {
		reply.sends = nil
		if err := r.Route(context.Background(), msgFrom("admin123", "/help", reply)); err != nil {
			t.Fatalf("Route message %d: %v", i+1, err)
		}
		assertNotRefused(t, reply.sends)
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "/status") {
			t.Fatalf("message %d: unexpected reply %v", i+1, reply.sends)
		}
	}
}

func TestBootstrapAdminDoesNotWeakenDenyForOthers(t *testing.T) {
	client := &fakeRelayClient{sessionID: "sess-new"}
	overrideRepo := newFakeOverrideRepo()
	st := &fakeStore{
		sessionRepo:  &fakeSessionRepo{},
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrideRepo,
		scheduleRepo: &fakeScheduleRepo{},
	}
	provider := &fakeInstanceProvider{client: client}
	r := New(provider, st, "/default-workdir", "admin123", testRouterConfig())
	reply := &fakeReplyCtx{}

	err := r.Route(context.Background(), msgFrom("stranger", "hello", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if client.lastMsg != "" {
		t.Fatal("stranger should be denied")
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Access denied") {
		t.Fatalf("expected access denied, got %v", reply.sends)
	}
}

func TestListenModeEnforcement(t *testing.T) {
	tests := []struct {
		name       string
		listenMode string
		isMention  bool
		isThread   bool
		isCommand  bool
		wantFwd    bool
	}{
		{"mention mode, no mention", "mention", false, false, false, false},
		{"mention mode, with mention", "mention", true, false, false, true},
		{"all mode, no mention", "all", false, false, false, true},
		{"all mode, with mention", "all", true, false, false, true},
		{"thread mode, in thread", "thread", false, true, false, true},
		{"thread mode, not thread no mention", "thread", false, false, false, false},
		{"thread mode, not thread with mention", "thread", true, false, false, true},
		{"no channel row defaults to mention, no mention", "", false, false, false, false},
		{"no channel row defaults to mention, with mention", "", true, false, false, true},
		{"command bypasses listen mode", "mention", false, false, true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, client, reply, overrideRepo := newTestRouterWithAccess()
			overrideRepo.overrides["telegram:chat1:user1"] = &store.UserOverride{
				ChannelID: "chat1", Platform: "telegram", UserID: "user1",
			}

			if tt.listenMode != "" {
				st := r.store.(*fakeStore)
				st.channelRepo.channels["telegram:chat1"] = &store.Channel{
					ChannelID:  "chat1",
					Platform:   "telegram",
					ListenMode: tt.listenMode,
				}
			}

			text := "hello"
			if tt.isCommand {
				text = "/help"
			}

			m := channel.IncomingMessage{
				Platform:  "telegram",
				ChannelID: "chat1",
				UserID:    "user1",
				Text:      text,
				IsMention: tt.isMention,
				IsThread:  tt.isThread,
				ReplyCtx:  reply,
			}

			if err := r.Route(context.Background(), m); err != nil {
				t.Fatalf("Route: %v", err)
			}
			if !tt.isCommand && tt.wantFwd {
				waitForDispatch(t, client)
				waitForResponse(t, r)
			}

			if tt.isCommand {
				if len(reply.sends) == 0 {
					t.Fatal("expected command response")
				}
				return
			}

			gotFwd := client.lastMsg != ""
			if gotFwd != tt.wantFwd {
				t.Fatalf("forwarded = %v, want %v", gotFwd, tt.wantFwd)
			}
		})
	}
}

func TestChannelViewDefault(t *testing.T) {
	r, _, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/channel", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "mention") {
		t.Fatalf("expected default listen mode 'mention', got: %v", reply.sends)
	}
}

func TestChannelViewSet(t *testing.T) {
	r, _, reply := newTestRouter()

	err := r.Route(context.Background(), msg("/channel all", reply))
	if err != nil {
		t.Fatalf("Route set: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "all") {
		t.Fatalf("expected confirmation with 'all', got: %v", reply.sends)
	}

	reply2 := &fakeReplyCtx{}
	err = r.Route(context.Background(), msg("/channel", reply2))
	if err != nil {
		t.Fatalf("Route view: %v", err)
	}
	if len(reply2.sends) == 0 || !strings.Contains(reply2.sends[0], "all") {
		t.Fatalf("expected stored mode 'all', got: %v", reply2.sends)
	}
}

func TestChannelInvalidMode(t *testing.T) {
	r, _, reply := newTestRouter()
	err := r.Route(context.Background(), msg("/channel banana", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Usage") {
		t.Fatalf("expected usage help for invalid mode, got: %v", reply.sends)
	}
}

func TestChannelListedSenderSetsMode(t *testing.T) {
	r, _, reply, _ := newTestRouterWithAccess()

	err := r.Route(context.Background(), msg("/channel all", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Listen mode set: all") {
		t.Fatalf("expected listed sender to set mode, got: %v", reply.sends)
	}
}

func TestChannelThreadIsolation(t *testing.T) {
	r, _, _ := newTestRouter()
	st := r.store.(*fakeStore)
	st.overrideRepo.overrides["telegram:thread1:user1"] = &store.UserOverride{ChannelID: "thread1", Platform: "telegram", UserID: "user1"}

	reply := &fakeReplyCtx{}
	if err := r.Route(context.Background(), msgIn("thread1", "/channel thread", reply)); err != nil {
		t.Fatalf("Route thread channel: %v", err)
	}

	threadCh := st.channelRepo.channels["telegram:thread1"]
	if threadCh == nil || threadCh.ListenMode != "thread" {
		t.Fatalf("thread listen_mode = %+v, want 'thread'", threadCh)
	}
	if parent := st.channelRepo.channels["telegram:chat1"]; parent != nil && parent.ListenMode == "thread" {
		t.Fatalf("parent listen_mode should not be changed, got %q", parent.ListenMode)
	}
}

func TestPassthroughContainsNoScheduleToken(t *testing.T) {
	r, client, reply := newTestRouter()

	if err := r.Route(context.Background(), msg("hello world", reply)); err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)
	if strings.Contains(client.rawMsg, "schedule_token") {
		t.Fatalf("agent-bound text must not contain schedule_token, got: %q", client.rawMsg)
	}
	if client.rawMsg != "hello world" {
		t.Fatalf("agent-bound text = %q, want 'hello world'", client.rawMsg)
	}
}

func TestResponseWiringScheduleAttribution(t *testing.T) {
	r, client, reply := newTestRouter()
	attrib := attribution.NewStore(30 * time.Second)
	r.SetAttributionStore(attrib)

	cronExpr := "0 9 * * 1-5"
	prompt := "hello"
	humanSched := "weekdays at 9am"
	fp := attribution.Fingerprint(cronExpr, prompt, humanSched)

	inputJSON, _ := json.Marshal(map[string]any{
		"cron_expression": cronExpr,
		"prompt":          prompt,
		"human_schedule":  humanSched,
	})

	client.customEvents = []relay.Event{
		{
			Type:      relay.EventTool,
			Delta:     "schedule_task",
			ToolInput: inputJSON,
		},
	}

	if err := r.Route(context.Background(), msg("schedule hello", reply)); err != nil {
		t.Fatalf("Route: %v", err)
	}
	waitForDispatch(t, client)
	waitForResponse(t, r)

	platform, channelID, ok := attrib.Pop(fp)
	if !ok {
		t.Fatal("expected attribution store to be populated by response stream event")
	}
	if platform != "telegram" || channelID != "chat1" {
		t.Fatalf("unexpected attribution: platform=%s channelID=%s", platform, channelID)
	}
}

func TestShortFormCommandsAndLegacyAliases(t *testing.T) {
	r, client, reply, _ := newTestRouterWithAccess()
	client.providers = modelTestProviders()

	tests := []struct {
		input        string
		wantSend     string
		wantPassthru string
	}{
		{input: "/help", wantSend: "OCCA commands:"},
		{input: "/status", wantSend: "Agent connected"},
		{input: "/session", wantSend: "Page 1/1 · Sessions"},
		{input: "/session list", wantSend: "Usage: /session"},
		{input: "/reset", wantSend: "Session reset"},
		{input: "/dir", wantSend: "Workdir:"},
		{input: "/allow user2", wantPassthru: "/allow user2"},
		{input: "/deny user2", wantPassthru: "/deny user2"},
		{input: "/admin user2", wantPassthru: "/admin user2"},
		{input: "/channel all", wantSend: "Listen mode set: all"},
		{input: "/model openai/gpt-4o", wantSend: "Channel model set: openai/gpt-4o"},
		{input: "/schedules", wantSend: "Scheduler not available"},
		{input: "/unknown_cmd arg", wantPassthru: "/unknown_cmd arg"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			reply.sends = nil
			client.lastCmd = ""
			err := r.Route(context.Background(), msg(tt.input, reply))
			if err != nil {
				t.Fatalf("Route(%q): %v", tt.input, err)
			}
			if tt.wantSend != "" {
				if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], tt.wantSend) {
					t.Fatalf("Route(%q) response = %v, want substring %q", tt.input, reply.sends, tt.wantSend)
				}
			}
			if tt.wantPassthru != "" {
				waitForDispatch(t, client)
				waitForResponse(t, r)
				if client.lastCmd != tt.wantPassthru {
					t.Fatalf("Route(%q) lastCmd = %q, want %q", tt.input, client.lastCmd, tt.wantPassthru)
				}
			}
		})
	}
}

func TestHandleStopWithActiveSession(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx := context.Background()

	err := r.store.SessionRepo().SetActive(ctx, "telegram", "chat1", "", "user1", "sess-active", 0)
	if err != nil {
		t.Fatalf("SetActive: %v", err)
	}

	err = r.Route(ctx, msg("/stop", reply))
	if err != nil {
		t.Fatalf("Route /stop: %v", err)
	}

	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Stopped. Your conversation is kept") {
		t.Fatalf("expected stopped message, got: %v", reply.sends)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.abortCalls) != 1 || client.abortCalls[0] != "sess-active" {
		t.Fatalf("expected AbortSession call for sess-active, got: %v", client.abortCalls)
	}
}

func TestHandleStopNoActiveSession(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx := context.Background()

	err := r.Route(ctx, msg("/stop", reply))
	if err != nil {
		t.Fatalf("Route /stop: %v", err)
	}

	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Nothing running to stop (no active session).") {
		t.Fatalf("expected nothing running message, got: %v", reply.sends)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.abortCalls) != 0 {
		t.Fatalf("expected 0 AbortSession calls, got: %v", client.abortCalls)
	}
}

func TestHandleStopCallback(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx := context.Background()

	err := r.store.SessionRepo().SetActive(ctx, "telegram", "chat1", "", "user1", "sess-active", 0)
	if err != nil {
		t.Fatalf("SetActive: %v", err)
	}

	cbMsg := channel.IncomingMessage{
		Platform:     "telegram",
		ChannelID:    "chat1",
		UserID:       "user1",
		IsCallback:   true,
		CallbackData: "stop:sess-active",
		CallbackRef:  fakeRef{id: "msg-1"},
		ReplyCtx:     reply,
	}

	err = r.Route(ctx, cbMsg)
	if err != nil {
		t.Fatalf("Route stop callback: %v", err)
	}

	if len(reply.edits) == 0 || !strings.Contains(reply.edits[0], "Stopped. Your conversation is kept") {
		t.Fatalf("expected stopped message edit, got: %v", reply.edits)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.abortCalls) != 1 || client.abortCalls[0] != "sess-active" {
		t.Fatalf("expected AbortSession call for sess-active, got: %v", client.abortCalls)
	}
}

func TestHandleSteerWithActiveSession(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx := context.Background()

	err := r.store.SessionRepo().SetActive(ctx, "telegram", "chat1", "", "user1", "sess-active", 0)
	if err != nil {
		t.Fatalf("SetActive: %v", err)
	}

	err = r.Route(ctx, msg("/steer build a website", reply))
	if err != nil {
		t.Fatalf("Route /steer: %v", err)
	}

	client.mu.Lock()
	if len(client.abortCalls) != 1 || client.abortCalls[0] != "sess-active" {
		client.mu.Unlock()
		t.Fatalf("expected AbortSession for sess-active, got: %v", client.abortCalls)
	}
	client.mu.Unlock()

	waitForDispatch(t, client)
	waitForResponse(t, r)

	client.mu.Lock()
	defer client.mu.Unlock()
	if client.createSessionCalls != 0 {
		t.Fatalf("expected 0 CreateSession calls, got %d", client.createSessionCalls)
	}
	if !strings.Contains(client.lastMsg, "New direction (previous task cancelled): build a website") {
		t.Fatalf("expected steer preamble in prompt, got: %q", client.lastMsg)
	}
}

func TestHandleSteerNoArgs(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx := context.Background()

	err := r.Route(ctx, msg("/steer", reply))
	if err != nil {
		t.Fatalf("Route /steer: %v", err)
	}

	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Usage: /steer") {
		t.Fatalf("expected usage message, got: %v", reply.sends)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.abortCalls) != 0 {
		t.Fatalf("expected 0 AbortSession calls, got: %v", client.abortCalls)
	}
}

func TestHandleSteerNoSession(t *testing.T) {
	r, client, reply := newTestRouter()
	ctx := context.Background()

	err := r.Route(ctx, msg("/steer initial direction", reply))
	if err != nil {
		t.Fatalf("Route /steer: %v", err)
	}

	client.mu.Lock()
	if len(client.abortCalls) != 0 {
		client.mu.Unlock()
		t.Fatalf("expected 0 AbortSession calls, got: %v", client.abortCalls)
	}
	client.mu.Unlock()

	waitForDispatch(t, client)
	waitForResponse(t, r)

	client.mu.Lock()
	defer client.mu.Unlock()
	if client.lastMsg != "initial direction" {
		t.Fatalf("expected prompt without preamble, got: %q", client.lastMsg)
	}
}

func TestStopAndSteerHelpAndMenu(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	rawHelp := r.helpText()
	if !strings.Contains(rawHelp, "• /stop — stop the running response (session kept)") {
		t.Fatalf("raw help text missing /stop: %s", rawHelp)
	}
	if !strings.Contains(rawHelp, "• /steer <direction> — stop and redirect the agent (session kept)") {
		t.Fatalf("raw help text missing /steer: %s", rawHelp)
	}

	err := r.Route(ctx, msg("/help", reply))
	if err != nil {
		t.Fatalf("Route /help: %v", err)
	}

	if len(reply.sends) == 0 {
		t.Fatal("expected help response")
	}
	helpText := reply.sends[0]
	if !strings.Contains(helpText, "/stop") {
		t.Fatalf("help text missing /stop: %s", helpText)
	}
	if !strings.Contains(helpText, "/steer") {
		t.Fatalf("help text missing /steer: %s", helpText)
	}

	menu := r.MenuCommands()
	foundStop := false
	foundSteer := false
	for _, cmd := range menu {
		if cmd.Alias == "stop" {
			foundStop = true
		}
		if cmd.Alias == "steer" {
			foundSteer = true
			if !cmd.HasArgs {
				t.Fatalf("expected steer HasArgs == true")
			}
		}
	}
	if !foundStop {
		t.Fatal("menu missing stop command")
	}
	if !foundSteer {
		t.Fatal("menu missing steer command")
	}
}

func TestStatusShowsActiveSessionTitle(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-titled",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-titled", Title: "llm-runtime PR #54 resolve config", Active: true, CreatedAt: time.Now().Unix()},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/status", reply))
	if err != nil {
		t.Fatalf("Route /status: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected status response")
	}
	want := "Session: llm-runtime PR #54 resolve config (sess-titled)"
	if !strings.Contains(reply.sends[0], want) {
		t.Fatalf("expected status to contain %q, got %q", want, reply.sends[0])
	}
}

func TestStatusShowsUntitledSessionIDOnly(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-untitled",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-untitled", Title: "", Active: true, CreatedAt: time.Now().Unix()},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/status", reply))
	if err != nil {
		t.Fatalf("Route /status: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected status response")
	}
	if !strings.Contains(reply.sends[0], "Session: sess-untitled") {
		t.Fatalf("expected status to contain Session: sess-untitled, got %q", reply.sends[0])
	}
	if strings.Contains(reply.sends[0], "Session:  (") {
		t.Fatalf("unexpected empty title parens in status: %q", reply.sends[0])
	}
}

func TestBareSessionRendersNumberedPicker(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	now := time.Now().Unix()
	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "Active Feature", Active: true, CreatedAt: now - 120},
			{ID: 2, AgentSessionID: "sess-2", Title: "Older Feature", Active: false, CreatedAt: now - 3600},
			{ID: 3, AgentSessionID: "sess-3", Title: "", Active: false, CreatedAt: now - 7200},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/session", reply))
	if err != nil {
		t.Fatalf("Route /session: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected picker response")
	}
	text := reply.sends[0]
	if !strings.Contains(text, "Page 1/1 · Sessions") {
		t.Fatalf("expected Page 1/1 header, got %q", text)
	}
	if !strings.Contains(text, "1. → Active Feature (2m ago)") {
		t.Fatalf("expected active row formatted with arrow, got %q", text)
	}
	if !strings.Contains(text, "2.   Older Feature (1h ago)") {
		t.Fatalf("expected second row formatted, got %q", text)
	}
	if !strings.Contains(text, "3.   sess-3 (2h ago)") {
		t.Fatalf("expected untitled third row fallback to id, got %q", text)
	}

	if len(reply.buttons) == 0 || len(reply.buttons[0]) != 3 {
		t.Fatalf("expected 3 buttons, got %v", reply.buttons)
	}
	b1 := reply.buttons[0][0]
	if b1.Label != "1" || b1.Value != "switch:sess-1" || b1.Row != 1 {
		t.Fatalf("unexpected button 1: %+v", b1)
	}
}

func TestSessionPickerBoundedToMax(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	var sessions []store.Session
	for i := 1; i <= 10; i++ {
		sessions = append(sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("sess-%d", i),
			Title:          fmt.Sprintf("Session %d", i),
			Active:         i == 1,
			CreatedAt:      time.Now().Unix() - int64(i*60),
		})
	}

	stRepo := &fakeSessionRepo{activeID: "sess-1", sessions: sessions}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/session", reply))
	if err != nil {
		t.Fatalf("Route /session: %v", err)
	}
	if len(reply.buttons) == 0 || len(reply.buttons[0]) != 7 {
		t.Fatalf("expected %d buttons (6 session + 1 nav), got %d", 7, len(reply.buttons[0]))
	}
}

func TestSessionSwitchFullID(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "Old Session", Active: true},
			{ID: 2, AgentSessionID: "sess-2", Title: "Target Session", Active: false},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/session switch sess-2", reply))
	if err != nil {
		t.Fatalf("Route switch full id: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected reply")
	}
	if !strings.Contains(reply.sends[0], "✅ Switched to Target Session (sess-2)") {
		t.Fatalf("unexpected reply: %q", reply.sends[0])
	}
	if stRepo.activeID != "sess-2" {
		t.Fatalf("expected activeID sess-2, got %q", stRepo.activeID)
	}
}

func TestSessionSwitchNumericIndex(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "First Session", Active: true},
			{ID: 2, AgentSessionID: "sess-2", Title: "Second Session", Active: false},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/session switch 2", reply))
	if err != nil {
		t.Fatalf("Route switch index 2: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected reply")
	}
	if !strings.Contains(reply.sends[0], "✅ Switched to Second Session (sess-2)") {
		t.Fatalf("unexpected reply: %q", reply.sends[0])
	}
	if stRepo.activeID != "sess-2" {
		t.Fatalf("expected activeID sess-2, got %q", stRepo.activeID)
	}
}

func TestSessionSwitchTitleSubstringUnique(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "Fix authentication bug", Active: true},
			{ID: 2, AgentSessionID: "sess-2", Title: "Optimize SQL queries", Active: false},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/session switch sql", reply))
	if err != nil {
		t.Fatalf("Route switch substring: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected reply")
	}
	if !strings.Contains(reply.sends[0], "✅ Switched to Optimize SQL queries (sess-2)") {
		t.Fatalf("unexpected reply: %q", reply.sends[0])
	}
	if stRepo.activeID != "sess-2" {
		t.Fatalf("expected activeID sess-2, got %q", stRepo.activeID)
	}
}

func TestSessionSwitchTitleSubstringAmbiguous(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "Fix auth bug in handler", Active: true},
			{ID: 2, AgentSessionID: "sess-2", Title: "Fix UI bug in picker", Active: false},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	err := r.Route(context.Background(), msg("/session switch bug", reply))
	if err != nil {
		t.Fatalf("Route switch ambiguous: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected reply")
	}
	if !strings.Contains(reply.sends[0], `Multiple sessions match "bug" — pick one:`) {
		t.Fatalf("expected ambiguous picker header, got %q", reply.sends[0])
	}
	if stRepo.activeID != "sess-1" {
		t.Fatalf("expected activeID unchanged sess-1, got %q", stRepo.activeID)
	}
}

func TestSessionSwitchCancelsAndDrainsQueue(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "Old", Active: true},
			{ID: 2, AgentSessionID: "sess-2", Title: "New", Active: false},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	key := responseKey{platform: "telegram", channelID: "chat1", threadID: "", userID: "user1"}
	r.responses.acquire(key, func() {})
	r.responses.enqueue(key, context.Background(), msg("queued msg 1", reply))
	r.responses.enqueue(key, context.Background(), msg("queued msg 2", reply))

	err := r.Route(context.Background(), msg("/session switch sess-2", reply))
	if err != nil {
		t.Fatalf("Route switch with queue: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected reply")
	}
	if !strings.Contains(reply.sends[0], "Cleared 2 queued message(s) from the previous session.") {
		t.Fatalf("expected cleared queued message count in reply, got %q", reply.sends[0])
	}
}

func TestCallbackSwitchSuccessAndDeadID(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}

	stRepo := &fakeSessionRepo{
		activeID: "sess-1",
		sessions: []store.Session{
			{ID: 1, AgentSessionID: "sess-1", Title: "First", Active: true},
			{ID: 2, AgentSessionID: "sess-2", Title: "Second", Active: false},
		},
	}
	r.store = &fakeStore{
		sessionRepo:  stRepo,
		channelRepo:  newFakeChannelRepo(),
		overrideRepo: overrides,
		scheduleRepo: &fakeScheduleRepo{},
	}

	cbMsg := channel.IncomingMessage{
		Platform:     "telegram",
		ChannelID:    "chat1",
		UserID:       "user1",
		IsCallback:   true,
		CallbackData: "switch:sess-2",
		CallbackRef:  fakeRef{id: "msg-1"},
		ReplyCtx:     reply,
	}

	err := r.Route(context.Background(), cbMsg)
	if err != nil {
		t.Fatalf("Route callback switch: %v", err)
	}
	if stRepo.activeID != "sess-2" {
		t.Fatalf("expected activeID sess-2, got %q", stRepo.activeID)
	}
	if len(reply.edits) == 0 || !strings.Contains(reply.edits[0], "✅ Switched to Second (sess-2)") {
		t.Fatalf("expected edit with switched text, got %v", reply.edits)
	}

	deadCbMsg := channel.IncomingMessage{
		Platform:     "telegram",
		ChannelID:    "chat1",
		UserID:       "user1",
		IsCallback:   true,
		CallbackData: "switch:sess-dead",
		CallbackRef:  fakeRef{id: "msg-1"},
		ReplyCtx:     reply,
	}

	reply.edits = nil
	err = r.Route(context.Background(), deadCbMsg)
	if err != nil {
		t.Fatalf("Route callback switch dead: %v", err)
	}
	if len(reply.edits) == 0 || reply.edits[0] != "Session not found." {
		t.Fatalf("expected Session not found. edit, got %v", reply.edits)
	}
}

func TestSessionPickerPagination(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	// Create 13 sessions for chat1 / user1
	var sessions []store.Session
	now := time.Now()
	for i := 1; i <= 13; i++ {
		sessID := fmt.Sprintf("sess-%02d", i)
		sessions = append(sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: sessID,
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user1",
			Active:         (i == 13),
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(), // i=13 is most recent
		})
	}
	// Store in fakeSessionRepo in created_at DESC order (sess-13 down to sess-01)
	fakeRepo := r.store.SessionRepo().(*fakeSessionRepo)
	for i := len(sessions) - 1; i >= 0; i-- {
		fakeRepo.sessions = append(fakeRepo.sessions, sessions[i])
	}

	reply.sends = nil
	reply.buttons = nil
	err := r.Route(ctx, msg("/session", reply))
	if err != nil {
		t.Fatalf("Route /session: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected page 1 text")
	}
	out1 := reply.sends[0]
	if !strings.Contains(out1, "Page 1/3 · Sessions") {
		t.Fatalf("expected header 'Page 1/3 · Sessions', got %q", out1)
	}
	if !strings.Contains(out1, "1. → sess-13") || !strings.Contains(out1, "6.   sess-08") {
		t.Fatalf("unexpected page 1 rows: %q", out1)
	}
	if len(reply.buttons) == 0 || len(reply.buttons[0]) != 7 { // 6 session buttons + 1 nav button (Next)
		t.Fatalf("expected 7 buttons on page 1, got %v", reply.buttons)
	}
	navBtn1 := reply.buttons[0][len(reply.buttons[0])-1]
	if navBtn1.Label != "Next ▶️" || navBtn1.Value != "spage:2" {
		t.Fatalf("unexpected nav button on page 1: %+v", navBtn1)
	}

	reply.sends = nil
	reply.buttons = nil
	err = r.Route(ctx, msg("/session 2", reply))
	if err != nil {
		t.Fatalf("Route /session 2: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected page 2 text")
	}
	out2 := reply.sends[0]
	if !strings.Contains(out2, "Page 2/3 · Sessions") {
		t.Fatalf("expected header 'Page 2/3 · Sessions', got %q", out2)
	}
	if !strings.Contains(out2, "7.   sess-07") || !strings.Contains(out2, "12.   sess-02") {
		t.Fatalf("unexpected page 2 rows: %q", out2)
	}
	if len(reply.buttons) == 0 || len(reply.buttons[0]) != 8 { // 6 session buttons + 2 nav buttons (Prev, Next)
		t.Fatalf("expected 8 buttons on page 2, got %v", reply.buttons)
	}
	prevBtn2 := reply.buttons[0][len(reply.buttons[0])-2]
	nextBtn2 := reply.buttons[0][len(reply.buttons[0])-1]
	if prevBtn2.Label != "◀️ Prev" || prevBtn2.Value != "spage:1" {
		t.Fatalf("unexpected prev button on page 2: %+v", prevBtn2)
	}
	if nextBtn2.Label != "Next ▶️" || nextBtn2.Value != "spage:3" {
		t.Fatalf("unexpected next button on page 2: %+v", nextBtn2)
	}

	reply.sends = nil
	reply.buttons = nil
	err = r.Route(ctx, msg("/session 3", reply))
	if err != nil {
		t.Fatalf("Route /session 3: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected page 3 text")
	}
	out3 := reply.sends[0]
	if !strings.Contains(out3, "Page 3/3 · Sessions") {
		t.Fatalf("expected header 'Page 3/3 · Sessions', got %q", out3)
	}
	if !strings.Contains(out3, "13.   sess-01") {
		t.Fatalf("unexpected page 3 rows: %q", out3)
	}
	if len(reply.buttons) == 0 || len(reply.buttons[0]) != 2 { // 1 session button + 1 nav button (Prev)
		t.Fatalf("expected 2 buttons on page 3, got %v", reply.buttons)
	}
	prevBtn3 := reply.buttons[0][len(reply.buttons[0])-1]
	if prevBtn3.Label != "◀️ Prev" || prevBtn3.Value != "spage:2" {
		t.Fatalf("unexpected prev button on page 3: %+v", prevBtn3)
	}
}

func TestSessionPickerSinglePageShowsPageIndicator(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	// Create 3 sessions for chat1 / user1 (single page).
	fakeRepo := r.store.SessionRepo().(*fakeSessionRepo)
	now := time.Now()
	for i := 1; i <= 3; i++ {
		fakeRepo.sessions = append(fakeRepo.sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("sess-%02d", i),
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user1",
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(),
		})
	}

	reply.sends = nil
	err := r.Route(ctx, msg("/session", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(reply.sends) == 0 {
		t.Fatal("expected picker response")
	}
	out := reply.sends[0]
	if !strings.Contains(out, "Page 1/1 · Sessions") {
		t.Fatalf("expected Page 1/1 indicator on a single-page picker, got %q", out)
	}
	if !strings.Contains(out, "1.   sess-03 (0m ago)") {
		t.Fatalf("expected newest session first, got %q", out)
	}
}

func TestSessionPickerCap40(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	// Create 40 sessions
	now := time.Now()
	fakeRepo := r.store.SessionRepo().(*fakeSessionRepo)
	for i := 40; i >= 1; i-- {
		fakeRepo.sessions = append(fakeRepo.sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("sess-%02d", i),
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user1",
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(),
		})
	}

	// Page 1: 5 pages total (capped at 30 sessions)
	reply.sends = nil
	err := r.Route(ctx, msg("/session 1", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !strings.Contains(reply.sends[0], "Page 1/5 · Sessions") {
		t.Fatalf("expected Page 1/5, got %q", reply.sends[0])
	}

	// Page 5
	reply.sends = nil
	reply.buttons = nil
	err = r.Route(ctx, msg("/session 5", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	out5 := reply.sends[0]
	if !strings.Contains(out5, "Page 5/5 · Sessions") {
		t.Fatalf("expected Page 5/5, got %q", out5)
	}
	if !strings.Contains(out5, "25.   sess-16") || !strings.Contains(out5, "30.   sess-11") {
		t.Fatalf("unexpected page 5 rows: %q", out5)
	}
	// Nav button should only be Prev (spage:4), no Next (spage:6)
	if len(reply.buttons) > 0 {
		for _, b := range reply.buttons[0] {
			if b.Label == "Next ▶️" {
				t.Fatalf("page 5 should not have Next button: %+v", reply.buttons[0])
			}
		}
	}

	// Page 6 request clamps to Page 5
	reply.sends = nil
	err = r.Route(ctx, msg("/session 6", reply))
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !strings.Contains(reply.sends[0], "Page 5/5 · Sessions") {
		t.Fatalf("expected clamp to Page 5/5, got %q", reply.sends[0])
	}
}

func TestSessionPageCallback(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	fakeRepo := r.store.SessionRepo().(*fakeSessionRepo)
	now := time.Now()
	for i := 12; i >= 1; i-- {
		fakeRepo.sessions = append(fakeRepo.sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("sess-%02d", i),
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user1",
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(),
		})
	}

	cbMsg := channel.IncomingMessage{
		Platform:     "telegram",
		ChannelID:    "chat1",
		UserID:       "user1",
		IsCallback:   true,
		CallbackData: "spage:2",
		CallbackRef:  fakeRef{id: "msg-1"},
		ReplyCtx:     reply,
	}
	reply.edits = nil
	reply.buttons = nil
	err := r.Route(ctx, cbMsg)
	if err != nil {
		t.Fatalf("Route spage callback: %v", err)
	}
	if len(reply.edits) == 0 || !strings.Contains(reply.edits[0], "Page 2/2 · Sessions") {
		t.Fatalf("expected edit to page 2, got %v", reply.edits)
	}
	if len(reply.buttons) == 0 || len(reply.buttons[0]) != 7 { // 6 session buttons + 1 prev nav button
		t.Fatalf("expected 7 edit buttons, got %v", reply.buttons)
	}

	cbMsg.CallbackData = "spage:99"
	reply.edits = nil
	err = r.Route(ctx, cbMsg)
	if err != nil {
		t.Fatalf("Route spage:99: %v", err)
	}
	if len(reply.edits) == 0 || !strings.Contains(reply.edits[0], "Page 2/2 · Sessions") {
		t.Fatalf("expected clamp to page 2, got %v", reply.edits)
	}

	cbMsg.CallbackData = "spage:abc"
	reply.edits = nil
	err = r.Route(ctx, cbMsg)
	if err != nil {
		t.Fatalf("Route spage:abc: %v", err)
	}
	if len(reply.edits) == 0 || !strings.Contains(reply.edits[0], "Page 1/2 · Sessions") {
		t.Fatalf("expected default to page 1, got %v", reply.edits)
	}
}

func TestSessionSwitchAbsoluteIndexing(t *testing.T) {
	r, _, reply := newTestRouter()
	ctx := context.Background()

	fakeRepo := r.store.SessionRepo().(*fakeSessionRepo)
	now := time.Now()
	for i := 35; i >= 1; i-- {
		fakeRepo.sessions = append(fakeRepo.sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("sess-%02d", i),
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user1",
			Title:          fmt.Sprintf("Title %d", i),
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(), // sess-35 is index 0 (row 1 page 1), sess-29 is index 6 (row 1 page 2)
		})
	}

	// /session switch 7 -> matches 7th item (sess-29)
	reply.sends = nil
	err := r.Route(ctx, msg("/session switch 7", reply))
	if err != nil {
		t.Fatalf("Route switch 7: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Switched to Title 29 (sess-29)") {
		t.Fatalf("expected switch to sess-29, got %v", reply.sends)
	}

	// /session switch sess-01 -> full ID match beyond 30-browsable cap (sess-01 is item 35)
	reply.sends = nil
	err = r.Route(ctx, msg("/session switch sess-01", reply))
	if err != nil {
		t.Fatalf("Route switch sess-01: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[0], "Switched to Title 1 (sess-01)") {
		t.Fatalf("expected switch to sess-01, got %v", reply.sends)
	}
}

func TestSessionPickerConversationIsolation(t *testing.T) {
	r, _, reply, overrides := newTestRouterWithAccess()
	overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user1",
	}
	overrides.overrides["telegram:chat1:user2"] = &store.UserOverride{
		ChannelID: "chat1", Platform: "telegram", UserID: "user2",
	}
	ctx := context.Background()

	fakeRepo := r.store.SessionRepo().(*fakeSessionRepo)
	now := time.Now()
	for i := 1; i <= 8; i++ {
		fakeRepo.sessions = append(fakeRepo.sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("user1-sess-%d", i),
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user1",
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(),
		})
	}
	for i := 9; i <= 15; i++ {
		fakeRepo.sessions = append(fakeRepo.sessions, store.Session{
			ID:             int64(i),
			AgentSessionID: fmt.Sprintf("user2-sess-%d", i),
			Platform:       "telegram",
			ChannelID:      "chat1",
			UserID:         "user2",
			CreatedAt:      now.Add(time.Duration(i) * time.Minute).Unix(),
		})
	}

	msgUser1 := channel.IncomingMessage{
		Platform:  "telegram",
		ChannelID: "chat1",
		UserID:    "user1",
		Text:      "/session",
		ReplyCtx:  reply,
	}
	reply.sends = nil
	err := r.Route(ctx, msgUser1)
	if err != nil {
		t.Fatalf("Route user1: %v", err)
	}
	out1 := reply.sends[0]
	if !strings.Contains(out1, "user1-sess-8") {
		t.Fatalf("expected user1 session, got %q", out1)
	}
	if strings.Contains(out1, "user2-sess") {
		t.Fatalf("user1 picker contains user2 session: %q", out1)
	}

	msgUser2 := channel.IncomingMessage{
		Platform:  "telegram",
		ChannelID: "chat1",
		UserID:    "user2",
		Text:      "/session",
		ReplyCtx:  reply,
	}
	reply.sends = nil
	err = r.Route(ctx, msgUser2)
	if err != nil {
		t.Fatalf("Route user2: %v", err)
	}
	out2 := reply.sends[0]
	if !strings.Contains(out2, "user2-sess-15") {
		t.Fatalf("expected user2 session, got %q", out2)
	}
	if strings.Contains(out2, "user1-sess") {
		t.Fatalf("user2 picker contains user1 session: %q", out2)
	}
}

func TestSessionStateCommands(t *testing.T) {
	t.Run("compact with active session uses session model", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1",
		}
		_ = r.store.SessionRepo().SetActive(context.Background(), "telegram", "chat1", "", "user1", "active-sess-1", 100)
		client.sessionInfo = &relay.SessionInfo{
			Model: relay.ModelRef{ProviderID: "anthropic", ID: "claude-3-5-sonnet"},
		}

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/compact",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if client.createSessionCalls != 0 {
			t.Fatalf("createSessionCalls = %d, want 0", client.createSessionCalls)
		}
		if len(client.summarizeCalls) != 1 {
			t.Fatalf("summarizeCalls len = %d, want 1", len(client.summarizeCalls))
		}
		call := client.summarizeCalls[0]
		if call.sessionID != "active-sess-1" || call.providerID != "anthropic" || call.modelID != "claude-3-5-sonnet" {
			t.Fatalf("unexpected summarize call: %+v", call)
		}
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "Session compacted") {
			t.Fatalf("unexpected reply: %v", reply.sends)
		}
	})

	t.Run("compact without session model falls back to message model", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		client.providers = modelTestProviders()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1", Model: "openai/gpt-4o",
		}
		_ = r.store.SessionRepo().SetActive(context.Background(), "telegram", "chat1", "", "user1", "active-sess-2", 100)
		client.sessionInfo = &relay.SessionInfo{}

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/compact",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if len(client.summarizeCalls) != 1 {
			t.Fatalf("summarizeCalls len = %d, want 1", len(client.summarizeCalls))
		}
		call := client.summarizeCalls[0]
		if call.sessionID != "active-sess-2" || call.providerID != "openai" || call.modelID != "gpt-4o" {
			t.Fatalf("unexpected summarize call: %+v", call)
		}
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "Session compacted") {
			t.Fatalf("unexpected reply: %v", reply.sends)
		}
	})

	t.Run("compact with no active session", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1",
		}

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/compact",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if len(client.summarizeCalls) != 0 {
			t.Fatalf("summarizeCalls len = %d, want 0", len(client.summarizeCalls))
		}
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "No active session") {
			t.Fatalf("unexpected reply: %v", reply.sends)
		}
	})

	t.Run("compact surfaces server error in reply", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1",
		}
		_ = r.store.SessionRepo().SetActive(context.Background(), "telegram", "chat1", "", "user1", "active-sess-3", 100)
		client.sessionInfo = &relay.SessionInfo{
			Model: relay.ModelRef{ProviderID: "openai", ID: "gpt-4o"},
		}
		client.summarizeErr = errors.New("unconnected provider")

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/compact",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "unconnected provider") {
			t.Fatalf("expected error surfaced in reply, got %v", reply.sends)
		}
	})

	t.Run("undo resolves most recent user message", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1",
		}
		_ = r.store.SessionRepo().SetActive(context.Background(), "telegram", "chat1", "", "user1", "active-sess-4", 100)
		client.messages = []relay.MessageInfo{
			{ID: "msg-user-1", Role: "user", Created: 100},
			{ID: "msg-asst-1", Role: "assistant", Created: 101},
			{ID: "msg-user-2", Role: "user", Created: 102},
			{ID: "msg-asst-2", Role: "assistant", Created: 103},
		}

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/undo",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if client.createSessionCalls != 0 {
			t.Fatalf("createSessionCalls = %d, want 0", client.createSessionCalls)
		}
		if len(client.revertCalls) != 1 {
			t.Fatalf("revertCalls len = %d, want 1", len(client.revertCalls))
		}
		call := client.revertCalls[0]
		if call.sessionID != "active-sess-4" || call.messageID != "msg-user-2" {
			t.Fatalf("unexpected revert call: %+v", call)
		}
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "undone") {
			t.Fatalf("unexpected reply: %v", reply.sends)
		}
	})

	t.Run("undo with no session or no user message", func(t *testing.T) {
		t.Run("no session", func(t *testing.T) {
			r, client, reply, overrides := newTestRouterWithAccess()
			overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
				ChannelID: "chat1", Platform: "telegram", UserID: "user1",
			}

			msg := channel.IncomingMessage{
				Platform:  "telegram",
				ChannelID: "chat1",
				UserID:    "user1",
				Text:      "/undo",
				ReplyCtx:  reply,
			}
			if err := r.Route(context.Background(), msg); err != nil {
				t.Fatalf("Route: %v", err)
			}

			if len(client.revertCalls) != 0 {
				t.Fatalf("revertCalls len = %d, want 0", len(client.revertCalls))
			}
			if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "Nothing to undo") {
				t.Fatalf("unexpected reply: %v", reply.sends)
			}
		})

		t.Run("no user message", func(t *testing.T) {
			r, client, reply, overrides := newTestRouterWithAccess()
			overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
				ChannelID: "chat1", Platform: "telegram", UserID: "user1",
			}
			_ = r.store.SessionRepo().SetActive(context.Background(), "telegram", "chat1", "", "user1", "active-sess-5", 100)
			client.messages = []relay.MessageInfo{
				{ID: "msg-asst-1", Role: "assistant", Created: 100},
			}

			msg := channel.IncomingMessage{
				Platform:  "telegram",
				ChannelID: "chat1",
				UserID:    "user1",
				Text:      "/undo",
				ReplyCtx:  reply,
			}
			if err := r.Route(context.Background(), msg); err != nil {
				t.Fatalf("Route: %v", err)
			}

			if len(client.revertCalls) != 0 {
				t.Fatalf("revertCalls len = %d, want 0", len(client.revertCalls))
			}
			if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "Nothing to undo yet") {
				t.Fatalf("unexpected reply: %v", reply.sends)
			}
		})
	})

	t.Run("redo calls UnrevertSession", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1",
		}
		_ = r.store.SessionRepo().SetActive(context.Background(), "telegram", "chat1", "", "user1", "active-sess-6", 100)

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/redo",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if client.createSessionCalls != 0 {
			t.Fatalf("createSessionCalls = %d, want 0", client.createSessionCalls)
		}
		if len(client.unrevertCalls) != 1 || client.unrevertCalls[0] != "active-sess-6" {
			t.Fatalf("unrevertCalls = %v, want [active-sess-6]", client.unrevertCalls)
		}
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "restored") {
			t.Fatalf("unexpected reply: %v", reply.sends)
		}
	})

	t.Run("redo with no active session", func(t *testing.T) {
		r, client, reply, overrides := newTestRouterWithAccess()
		overrides.overrides["telegram:chat1:user1"] = &store.UserOverride{
			ChannelID: "chat1", Platform: "telegram", UserID: "user1",
		}

		msg := channel.IncomingMessage{
			Platform:  "telegram",
			ChannelID: "chat1",
			UserID:    "user1",
			Text:      "/redo",
			ReplyCtx:  reply,
		}
		if err := r.Route(context.Background(), msg); err != nil {
			t.Fatalf("Route: %v", err)
		}

		if len(client.unrevertCalls) != 0 {
			t.Fatalf("unrevertCalls len = %d, want 0", len(client.unrevertCalls))
		}
		if len(reply.sends) != 1 || !strings.Contains(reply.sends[0], "No active session") {
			t.Fatalf("unexpected reply: %v", reply.sends)
		}
	})

	t.Run("commands present in help text and menu commands", func(t *testing.T) {
		r, _, _, _ := newTestRouterWithAccess()
		help := r.helpText()
		for _, cmd := range []string{"/compact", "/undo", "/redo"} {
			if !strings.Contains(help, cmd) {
				t.Fatalf("help text missing %s", cmd)
			}
		}

		menu := r.MenuCommands()
		aliases := make(map[string]bool)
		for _, m := range menu {
			aliases[m.Alias] = true
		}
		for _, cmd := range []string{"compact", "undo", "redo"} {
			if !aliases[cmd] {
				t.Fatalf("MenuCommands missing %s", cmd)
			}
		}
	})
}

func TestOperatorCommandHookRoutesBeforeCommands(t *testing.T) {
	r, _, reply := newTestRouter()
	if !r.isOccaCommand("/queue") {
		t.Fatal("/queue must route as an occa command (registered fallback)")
	}
	called := false
	r.SetOperatorCommandHook(func(ctx context.Context, msg channel.IncomingMessage, name, args string) (string, bool, error) {
		called = true
		if name != "queue" || args != "7" {
			t.Fatalf("hook got %q %q", name, args)
		}
		return "queue-state", true, nil
	})
	m := msg("/queue 7", reply)
	m.ThreadID = "thread-1"
	m.IsThread = true
	if err := r.Route(context.Background(), m); err != nil {
		t.Fatalf("route: %v", err)
	}
	if !called {
		t.Fatal("operator hook was not called")
	}
	if len(reply.sends) == 0 || reply.sends[len(reply.sends)-1] != "queue-state" {
		t.Fatalf("reply not delivered: %v", reply.sends)
	}
}

func TestOperatorHookUnhandledFallsThrough(t *testing.T) {
	r, _, reply := newTestRouter()
	r.SetOperatorCommandHook(func(ctx context.Context, msg channel.IncomingMessage, name, args string) (string, bool, error) {
		return "", false, nil
	})
	if !r.isOccaCommand("/queue") {
		t.Fatal("/queue must route to handleCommand")
	}
	m := msg("/queue", reply)
	if err := r.Route(context.Background(), m); err != nil {
		t.Fatalf("route: %v", err)
	}
	if len(reply.sends) == 0 || !strings.Contains(reply.sends[len(reply.sends)-1], "PR thread") {
		t.Fatalf("unhandled operator command should hint at the PR thread: %v", reply.sends)
	}
}

func TestMenuListsOperatorCommands(t *testing.T) {
	r, _, _ := newTestRouter()
	names := map[string]bool{}
	for _, m := range r.MenuCommands() {
		names[m.Alias] = true
	}
	for _, c := range operatorThreadCommands {
		if !names[c.name] {
			t.Fatalf("menu missing /%s", c.name)
		}
	}
}
