package router

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/anggasct/occa/internal/attribution"
	"github.com/anggasct/occa/internal/channel"
	"github.com/anggasct/occa/internal/health"
	"github.com/anggasct/occa/internal/loop"
	"github.com/anggasct/occa/internal/process"
	"github.com/anggasct/occa/internal/relay"
	"github.com/anggasct/occa/internal/render"
	"github.com/anggasct/occa/internal/skills"
	"github.com/anggasct/occa/internal/store"
)

var ErrDenied = errors.New("access denied")

const (
	accessDeniedMessage = "⚠️ Access denied. Your sender ID is not in this platform's allowlist."
	accessVerifyMessage = "⚠️ Unable to verify access. Try again."
)

type Command struct {
	Name    string
	Handler func(ctx context.Context, msg channel.IncomingMessage, args string) (string, error)
}

// operatorThreadCommands act on the PR their thread tracks. Each is handed
// to the operator hook, which owns what the command does; the list backs both
// the command table and the native menu.
var operatorThreadCommands = []struct{ name, description string }{
	{"queue", "Show the PR queue (in a PR thread)"},
	{"retry", "Re-run the PR task (in a PR thread)"},
	{"retry-with", "Re-run the PR task on another model (in a PR thread)"},
	{"unblock", "Release a blocked PR queue (in a PR thread)"},
	{"skip", "Skip the PR stage, with a reason (in a PR thread)"},
	{"cancel", "Cancel the PR queue (in a PR thread)"},
	{"recheck", "Re-read the live PR state of a blocked PR (in a PR thread)"},
	{"re-review", "Queue a fresh review of the PR head (in a PR thread)"},
	{"fix-ci", "Queue a CI fix run for a blocked PR (in a PR thread)"},
	{"fix-review", "Queue a review fix run for a blocked PR (in a PR thread)"},
	{"rebind", "Re-bind a PR thread that lost its binding (in a PR thread)"},
	{"merge-now", "Merge with a reason and a typed confirm (in a PR thread)"},
	{"approve", "Approve a stage waiting on a person (in a PR thread)"},
	{"reject", "Reject a stage, with a reason (in a PR thread)"},
	{"clean", "Clean a dirty workspace: mode and reason (in a PR thread)"},
}

func (r *Router) MenuCommands() []channel.MenuCommand {
	menu := []channel.MenuCommand{
		{Alias: "help", Description: "Show available commands"},
		{Alias: "status", Description: "Agent health and session info"},
		{Alias: "health", Description: "Show system health"},
		{Alias: "usage", Description: "Show token usage and estimated cost", HasArgs: true},
		{Alias: "session", Description: "Manage sessions: new, switch, or delete", HasArgs: true},
		{Alias: "stop", Description: "Stop the running response (session kept)"},
		{Alias: "steer", Description: "Stop and redirect the agent (session kept)", HasArgs: true},
		{Alias: "compact", Description: "Compact the current session context"},
		{Alias: "undo", Description: "Undo the last turn (message + file changes)"},
		{Alias: "redo", Description: "Restore a reverted turn"},
		{Alias: "reset", Description: "Clear current session and start fresh"},
		{Alias: "dir", Description: "View or set this channel's working directory", HasArgs: true},
		{Alias: "channel", Description: "View or set listen mode (mention, all, thread)", HasArgs: true},
		{Alias: "model", Description: "View, set, or search the active model", HasArgs: true},
		{Alias: "variants", Description: "List and set model reasoning variants", HasArgs: true},
		{Alias: "permissions", Description: "List / delete saved always-allow rules", HasArgs: true},
		{Alias: "agent", Description: "Browse, switch, or delete custom agents", HasArgs: true},
		{Alias: "schedules", Description: "View or delete scheduled tasks", HasArgs: true},
		{Alias: "loop", Description: "Repeat a prompt on an interval", HasArgs: true},
		{Alias: "loops", Description: "List active loops in this conversation"},
		{Alias: "skills", Description: "List the skills this workdir loads"},
	}
	for _, c := range operatorThreadCommands {
		menu = append(menu, channel.MenuCommand{Alias: c.name, Description: c.description, HasArgs: true})
	}
	return append(menu,
		channel.MenuCommand{Alias: "inbox", Description: "List the PRs that wait on you"},
		channel.MenuCommand{Alias: "digest", Description: "Show the last 24h summary"},
		channel.MenuCommand{Alias: "webhooks", Description: "Recent webhook delivery diagnostics"},
		channel.MenuCommand{Alias: "connect-repo", Description: "Show the 4-hook wiring checklist for owner/repo", HasArgs: true},
	)
}

type AgentInstance interface {
	Client() relay.Client
	End()
	PID() int
	Workdir() string
}

type InstanceProvider interface {
	Instance(ctx context.Context, workdir string) (AgentInstance, error)
	ForceStop(workdir string)
}

type DispatchLifecycle interface {
	DispatchRunStarted(repo, branch, taskID, sessionID, workdir string)
	DispatchRunFinished(ctx context.Context, repo, branch, taskID, sessionID, outcome string, denied bool)
}

type Router struct {
	commands               map[string]Command
	instances              InstanceProvider
	store                  store.Store
	health                 *health.Reporter
	defaultWorkdir         string
	adminID                string
	discordSenders         []string
	telegramSenders        []string
	startedAt              time.Time
	sched                  ScheduleStore
	loops                  *loop.Looper
	attrib                 *attribution.Store
	responses              *responseCoordinator
	permissions            *permissionBroker
	questions              *questionBroker
	modelBrowser           *modelBrowserBroker
	agentBrowser           *agentBrowserBroker
	agentTracker           *agentTracker
	recovery               *recoveryCoordinator
	recoveryBudget         time.Duration
	renderer               render.Renderer
	streamerNoEventTimeout time.Duration
	contextStaleAfter      time.Duration
	progressQuietThreshold time.Duration
	progressStalledAfter   time.Duration
	maxPickerSessions      int
	maxPickerPages         int
	usagePageSize          int
	usageDefaultWindow     time.Duration
	threadParentOf         func(threadID string) (string, error)
	rootCardEditor         func(ctx context.Context, platform, channelID, messageID, text string) error
	dispatchToken          string
	dispatchURL            string
	dispatchClient         *http.Client
	dispatchLifecycle      DispatchLifecycle
	connectDeps            *ConnectRepoDeps
	connectConfigPath      string
	operatorHook           func(ctx context.Context, msg channel.IncomingMessage, name, args string) (string, bool, error)
	taskActionHook         func(ctx context.Context, msg channel.IncomingMessage, action, repo, branch string) error
	taskRefResolver        func(id string) (string, string, bool)
	inboxHook              func(ctx context.Context, msg channel.IncomingMessage) (string, []channel.Button, error)
	digestHook             func(ctx context.Context, msg channel.IncomingMessage) (string, error)
	skills                 *skills.Injector
}

type ScheduleStore interface {
	ListSchedules(ctx context.Context, platform, channelID string) ([]store.Schedule, error)
	RemoveSchedule(ctx context.Context, platform, channelID string, id int64) error
}

func (r *Router) SetScheduler(s ScheduleStore) {
	r.sched = s
}

func (r *Router) SetRootCardEditor(editor func(ctx context.Context, platform, channelID, messageID, text string) error) {
	r.rootCardEditor = editor
}

func (r *Router) SetAttributionStore(s *attribution.Store) {
	r.attrib = s
}

func (r *Router) SetDispatchConfig(token, url string) {
	r.dispatchToken = strings.TrimSpace(token)
	r.dispatchURL = strings.TrimSpace(url)
	if r.dispatchClient == nil {
		r.dispatchClient = &http.Client{Timeout: dispatchHTTPTimeout}
	}
}

// SetTaskActionHook wires the PR action buttons (review, retry, cancel). The
// hook replies in the PR thread itself; the router never edits the card.
func (r *Router) SetTaskActionHook(hook func(ctx context.Context, msg channel.IncomingMessage, action, repo, branch string) error) {
	r.taskActionHook = hook
}

// SetTaskRefResolver resolves the id of a compact ta:<action>:<id> callback.
func (r *Router) SetTaskRefResolver(resolve func(id string) (string, string, bool)) {
	r.taskRefResolver = resolve
}

// SetInboxHook wires /inbox: the PRs that wait on the operator, with buttons.
func (r *Router) SetInboxHook(hook func(ctx context.Context, msg channel.IncomingMessage) (string, []channel.Button, error)) {
	r.inboxHook = hook
}

// SetDigestHook wires /digest: the daily digest, on demand.
func (r *Router) SetDigestHook(hook func(ctx context.Context, msg channel.IncomingMessage) (string, error)) {
	r.digestHook = hook
}

func (r *Router) SetOperatorCommandHook(hook func(ctx context.Context, msg channel.IncomingMessage, name, args string) (string, bool, error)) {
	r.operatorHook = hook
}

func (r *Router) SetDispatchLifecycle(l DispatchLifecycle) {
	r.dispatchLifecycle = l
}

func New(instances InstanceProvider, st store.Store, defaultWorkdir string, adminID string, cfg Config) *Router {
	return NewWithAllowlists(instances, st, defaultWorkdir, adminID, nil, nil, cfg)
}

func NewWithAllowlists(instances InstanceProvider, st store.Store, defaultWorkdir, adminID string, discordSenders, telegramSenders []string, cfg Config) *Router {
	r := &Router{
		commands:               make(map[string]Command),
		instances:              instances,
		store:                  st,
		defaultWorkdir:         defaultWorkdir,
		adminID:                strings.TrimSpace(adminID),
		discordSenders:         append([]string(nil), discordSenders...),
		telegramSenders:        append([]string(nil), telegramSenders...),
		startedAt:              time.Now(),
		responses:              newResponseCoordinator(cfg.MaxQueuedMessages),
		permissions:            newPermissionBroker(st.PermissionRuleRepo(), cfg.PermissionTombstoneTTL),
		questions:              newQuestionBroker(cfg.QuestionTombstoneTTL),
		modelBrowser:           newModelBrowserBroker(cfg.ModelBrowserTTL, cfg.ModelBrowserPage, cfg.ModelBrowserNavRows, cfg.ModelBrowserCap),
		agentBrowser:           newAgentBrowserBroker(cfg.AgentBrowserTTL, cfg.AgentBrowserCap),
		agentTracker:           newAgentTracker(),
		recovery:               newRecoveryCoordinator(cfg.RecoveryBaseBackoff, cfg.RecoveryMaxBackoff),
		recoveryBudget:         cfg.RecoveryBudget,
		renderer:               render.New(),
		streamerNoEventTimeout: cfg.StreamerNoEventTimeout,
		contextStaleAfter:      cfg.ContextStaleAfter,
		progressQuietThreshold: cfg.ProgressQuietThreshold,
		progressStalledAfter:   cfg.ProgressStalledAfter,
		maxPickerSessions:      cfg.MaxPickerSessions,
		maxPickerPages:         cfg.MaxPickerPages,
		usagePageSize:          cfg.UsagePageSize,
		usageDefaultWindow:     cfg.UsageDefaultWindow,
	}
	r.registerDefaults()
	return r
}

func (r *Router) Route(ctx context.Context, msg channel.IncomingMessage) error {
	// Drop messages when the surrounding context is already canceled (process
	// shutdown in progress): any store/agent work would only fail with
	// "context canceled" and emit misleading WARNs while the channel adapters
	// are being torn down.
	if err := ctx.Err(); err != nil {
		return nil
	}
	isOcca := r.isOccaCommand(msg.Text)
	inputKind := r.routeInputKind(msg, isOcca)
	originalChannelID := msg.ChannelID
	parent, source, err := r.resolveThreadParent(ctx, msg)
	if err != nil {
		if !errors.Is(err, ErrDenied) {
			slog.Warn("thread parent lookup failed", "platform", msg.Platform, "thread_id", msg.ThreadID, "error", err)
			r.reply(msg, accessVerifyMessage)
			return nil
		}
	} else if parent != "" && originalChannelID == msg.ThreadID && msg.ParentChannelID == "" {
		slog.Info("thread parent resolved", "platform", msg.Platform, "thread_id", msg.ThreadID, "parent", parent, "source", source)
		msg.ParentChannelID = parent
		msg.ChannelScopeUnresolved = false
	} else if parent != "" && originalChannelID == msg.ThreadID {
		slog.Info("thread parent resolved", "platform", msg.Platform, "thread_id", msg.ThreadID, "parent", parent, "source", source)
	}
	if msg.IsSelfDispatch {
		repo, branch, taskID, ok := channel.ParseDispatchSummary(msg.Text)
		if !ok {
			return nil
		}
		if r.dispatchLifecycle != nil {
			r.dispatchLifecycle.DispatchRunStarted(repo, branch, taskID, "", "")
		}
		msg.IsMention = true
	} else if err := r.authorize(ctx, msg); err != nil {
		if errors.Is(err, ErrDenied) {
			slog.Info("access denied", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", msg.ThreadID, "user_id", msg.UserID, "input_kind", inputKind, "outcome", "denied")
			r.reply(msg, accessDeniedMessage)
			return nil
		}

		slog.Error("access verification failed", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", msg.ThreadID, "user_id", msg.UserID, "input_kind", inputKind, "outcome", "error", "error", err)
		r.reply(msg, accessVerifyMessage)
		return nil
	}

	if isOwnedThreadMessage(msg) {
		if err := r.ensureThreadConfig(ctx, msg); err != nil {
			slog.Warn("router: materialize thread config failed", "platform", msg.Platform, "thread_id", msg.ThreadID, "error", err)
		}
	} else if msg.Platform == "discord" && msg.IsThread && msg.ThreadID != "" && msg.ParentChannelID != "" && msg.ParentChannelID != msg.ChannelID {
		if err := r.store.ThreadConfigRepo().SnapshotFromChannel(ctx, msg.Platform, msg.ParentChannelID, msg.ThreadID, r.defaultWorkdir); err != nil {
			slog.Warn("router: materialize thread config failed", "platform", msg.Platform, "thread_id", msg.ThreadID, "error", err)
		}
	}

	if msg.IsCallback {
		return r.handleCallback(ctx, msg)
	}

	if isOcca {
		return r.handleCommand(ctx, msg)
	}

	allowed, mode, err := r.listenModeDecision(ctx, msg)
	if err != nil {
		slog.Warn("router: listen mode resolution failed; message not processed", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", msg.ThreadID, "error", err)
		return nil
	}
	if !allowed {
		slog.Info("message ignored", "reason", "listen_mode", "location", listenModeLocation(msg), "mode", mode, "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", msg.ThreadID)
		return nil
	}

	return r.passthrough(ctx, msg)
}

func (r *Router) isOccaCommand(text string) bool {
	if !strings.HasPrefix(text, "/") {
		return false
	}
	trimmed := strings.TrimPrefix(text, "/")
	parts := strings.SplitN(trimmed, " ", 2)
	name := parts[0]
	_, ok := r.resolveCommand(name)
	return ok
}

// resolveCommand matches a canonical alias or the sanitized form a platform
// menu can advertise (Telegram allows only a-z, 0-9 and _ in command names).
func (r *Router) resolveCommand(name string) (Command, bool) {
	if cmd, ok := r.commands[name]; ok {
		return cmd, true
	}
	if !strings.Contains(name, "_") {
		return Command{}, false
	}
	cmd, ok := r.commands[strings.ReplaceAll(name, "_", "-")]
	return cmd, ok
}

func (r *Router) routeInputKind(msg channel.IncomingMessage, isOcca bool) string {
	if msg.IsCallback {
		return "callback"
	}
	if isOcca {
		return "occa_command"
	}
	return "message"
}

func (r *Router) reply(msg channel.IncomingMessage, text string) {
	if msg.ReplyCtx == nil {
		slog.Warn("reply has no reply context", "platform", msg.Platform, "channel_id", msg.ChannelID, "user_id", msg.UserID)
		return
	}
	for _, chunk := range r.outbound(msg.Platform, text) {
		if _, err := msg.ReplyCtx.Send(chunk); err != nil {
			slog.Warn("failed to send reply", "platform", msg.Platform, "channel_id", msg.ChannelID, "user_id", msg.UserID, "error", err)
			return
		}
	}
}

func (r *Router) outbound(platform, text string) []string {
	chunks, err := r.renderer.Render(text, render.PlatformFor(platform))
	if err != nil || len(chunks) == 0 {
		return []string{text}
	}
	return chunks
}

func (r *Router) inline(platform, text string) string {
	return strings.Join(r.outbound(platform, text), "\n")
}

func (r *Router) listenModeAllows(ctx context.Context, msg channel.IncomingMessage) bool {
	allowed, _, err := r.listenModeDecision(ctx, msg)
	if err != nil {
		return false
	}
	return allowed
}

func (r *Router) listenModeDecision(ctx context.Context, msg channel.IncomingMessage) (bool, string, error) {
	mode, err := r.effectiveListenMode(ctx, msg)
	if err != nil {
		return false, "", err
	}
	switch mode {
	case "all":
		return true, mode, nil
	case "thread":
		return msg.IsMention || (msg.IsThread && (msg.ThreadID == "" || isOwnedThreadMessage(msg))), mode, nil
	default:
		return msg.IsMention, mode, nil
	}
}

func (r *Router) authorize(_ context.Context, msg channel.IncomingMessage) error {
	if r.adminID != "" && strings.TrimSpace(msg.UserID) == r.adminID {
		return nil
	}
	var list []string
	switch msg.Platform {
	case "discord":
		list = r.discordSenders
	case "telegram":
		list = r.telegramSenders
	default:
		return ErrDenied
	}
	for _, id := range list {
		if strings.TrimSpace(msg.UserID) == id {
			return nil
		}
	}
	return ErrDenied
}

func (r *Router) handleCommand(ctx context.Context, msg channel.IncomingMessage) error {
	trimmed := strings.TrimPrefix(msg.Text, "/")
	parts := strings.SplitN(trimmed, " ", 2)
	name := parts[0]
	args := ""
	if len(parts) > 1 {
		args = parts[1]
	}

	if r.operatorHook != nil {
		if reply, handled, err := r.operatorHook(ctx, msg, name, args); handled {
			if err != nil {
				var replyErr *replyError
				message := "Command failed. Please try again."
				if errors.As(err, &replyErr) {
					message = replyErr.message
				} else {
					slog.Error("operator command failed", "command", name, "platform", msg.Platform, "channel_id", msg.ChannelID, "user_id", msg.UserID, "error", err)
				}
				r.reply(msg, "⚠️ "+message)
				return nil
			}
			r.reply(msg, reply)
			return nil
		}
	}

	cmd, ok := r.resolveCommand(name)
	if !ok {
		r.reply(msg, r.helpText())
		return nil
	}

	reply, err := cmd.Handler(ctx, msg, args)
	if err != nil {
		if errors.Is(err, errReplied) {
			return nil
		}
		var replyErr *replyError
		if !errors.As(err, &replyErr) || replyErr.cause != nil {
			slog.Error("command failed", "command", name, "platform", msg.Platform, "channel_id", msg.ChannelID, "user_id", msg.UserID, "error", err)
		}
		message := "Command failed. Please try again."
		if replyErr != nil {
			message = replyErr.message
		}
		r.reply(msg, "⚠️ "+message)
		return nil
	}
	r.reply(msg, reply)
	return nil
}

func (r *Router) clientFor(ctx context.Context, msg channel.IncomingMessage) (AgentInstance, error) {
	workdir, err := r.effectiveWorkdir(ctx, msg)
	if err != nil {
		return nil, fmt.Errorf("router: resolve workdir: %w", err)
	}
	return r.instances.Instance(ctx, workdir)
}

func conversationKey(msg channel.IncomingMessage) (threadID, userID string) {
	if msg.IsThread && msg.ThreadID != "" {
		return msg.ThreadID, ""
	}
	return "", msg.UserID
}

func (r *Router) passthrough(ctx context.Context, msg channel.IncomingMessage) error {
	// Shutdown race guard: when the root context is already canceled (process
	// shut down mid-drain), do not acquire a response slot or touch the store
	// with a dead context — drop the message quietly.
	if err := ctx.Err(); err != nil {
		return nil
	}
	threadID, userID := conversationKey(msg)
	key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
	taskCtx, cancel := context.WithCancel(ctx)
	if !r.responses.acquire(key, cancel) {
		cancel()
		depth, ok := r.responses.enqueue(key, ctx, msg)
		if ok {
			r.reply(msg, fmt.Sprintf("⏳ Queued — %d message(s) will run after the current response finishes.", depth))
			return nil
		}
		r.reply(msg, busyResponseMessage)
		return nil
	}

	if err := r.executePassthrough(taskCtx, cancel, key, msg); err != nil {
		// The canceled-after-acquire guard already released the slot and
		// handled the queue; a canceled drop is not a routing failure, so
		// keep shutdown quiet instead of logging a "route error".
		if errors.Is(err, errPassthroughCanceled) {
			return nil
		}
		return err
	}
	return nil
}

// queuedDispatch reports what happened to a queued message handed to the
// dispatcher.
type queuedDispatch int

const (
	// queuedDispatched means the message started its own turn.
	queuedDispatched queuedDispatch = iota
	// queuedBusy means another turn holds the slot, so the message stays queued.
	queuedBusy
	// queuedDropped means the message can no longer run.
	queuedDropped
)

// dispatchQueued hands the queued messages of a conversation to the next free
// turn. A message leaves the queue only when it is really dispatched, so the
// remainder cannot be stranded: the turn that runs next picks it up.
func (r *Router) dispatchQueued(key responseKey) {
	for {
		qmsg, ok := r.responses.popNext(key)
		if !ok {
			return
		}
		outcome := r.passthroughQueued(qmsg)
		if outcome == queuedBusy {
			r.responses.pushFront(key, qmsg)
			return
		}
		if outcome == queuedDropped {
			continue
		}
		return
	}
}

func (r *Router) passthroughQueued(qmsg queuedMessage) queuedDispatch {
	// Shutdown race guard: a queued message whose context is already canceled
	// (process shutting down) must not be dispatched — the store/agent work
	// would only fail with "context canceled" and emit misleading WARNs.
	if err := qmsg.ctx.Err(); err != nil {
		return queuedDropped
	}
	threadID, userID := conversationKey(qmsg.msg)
	key := responseKey{platform: qmsg.msg.Platform, channelID: qmsg.msg.ChannelID, threadID: threadID, userID: userID}
	taskCtx, cancel := context.WithCancel(qmsg.ctx)
	if !r.responses.acquire(key, cancel) {
		cancel()
		return queuedBusy
	}
	if err := r.executePassthrough(taskCtx, cancel, key, qmsg.msg); err != nil {
		if errors.Is(err, errPassthroughCanceled) {
			// The message was dropped by the canceled-after-acquire guard, not
			// dispatched. Report it as not dispatched so the caller can
			// continue with the remaining FIFO entries instead of treating the
			// nil return as a successful dispatch.
			return queuedDropped
		}
		slog.Error("queued message dispatch failed", "platform", key.platform, "channel_id", key.channelID, "user_id", key.userID, "error", err)
	}
	return queuedDispatched
}

func (r *Router) executePassthrough(taskCtx context.Context, cancel context.CancelFunc, key responseKey, msg channel.IncomingMessage) error {
	ctx := taskCtx
	threadID, userID := key.threadID, key.userID

	// Shutdown race guard (defense in depth): if the task context was canceled
	// between acquire and here (e.g. process shutdown began), release the slot
	// and drop the message instead of running store/agent work that will fail
	// with "context canceled". Another request may have enqueued in that
	// window, so mirror normal response finalization: drain the FIFO queue and
	// redispatch any entry whose context can still run. Entries with canceled
	// contexts are intentionally discarded (their work would only fail with
	// "context canceled" during shutdown) — nothing is left stranded.
	if err := ctx.Err(); err != nil {
		cancel()
		r.responses.release(key)
		r.dispatchQueued(key)
		return errPassthroughCanceled
	}

	if isOwnedThreadMessage(msg) {
		if err := r.ensureThreadConfig(ctx, msg); err != nil {
			slog.Warn("router: materialize thread config at session activation failed", "platform", msg.Platform, "thread_id", msg.ThreadID, "error", err)
		}
	}

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		if errors.Is(err, process.ErrReadinessTimeout) {
			workdir := ""
			if wd, wdErr := r.effectiveWorkdir(ctx, msg); wdErr == nil {
				workdir = wd
			}
			r.recordHealthError("agent not ready")
			r.recordRecoveryEvent(ctx, store.RecoveryEvent{
				Platform:      msg.Platform,
				ChannelID:     msg.ChannelID,
				ThreadID:      threadID,
				UserID:        userID,
				Workdir:       workdir,
				Trigger:       store.RecoveryTriggerReadinessTimeout,
				Outcome:       store.RecoveryOutcomeFailed,
				CorrelationID: newRecoveryID(),
				Detail:        truncateDetail(err.Error()),
			})
			r.reply(msg, agentStartFailedMessage)
		} else {
			r.recordHealthError("agent unreachable")
			r.reply(msg, "⚠️ Agent unreachable")
		}
		r.responses.release(key)
		r.dispatchQueued(key)
		return nil
	}

	preResolveActiveID, _, _ := r.store.SessionRepo().Active(ctx, msg.Platform, msg.ChannelID, threadID, userID)

	resolver := relay.NewSessionResolver(r.store.SessionRepo(), inst.Client())
	resolution, err := resolver.ResolveDetailed(ctx, msg.Platform, msg.ChannelID, threadID, userID, inst.PID())
	if err != nil {
		inst.End()
		r.recordHealthError("agent unreachable")
		r.responses.release(key)
		r.reply(msg, "⚠️ Agent unreachable")
		r.dispatchQueued(key)
		return nil
	}
	sessionID := resolution.SessionID
	sessionID = r.verifyResumedSession(ctx, msg, inst, threadID, userID, resolution, sessionID)

	if preResolveActiveID == "" {
		r.applyAgentDefault(ctx, msg, inst, sessionID)
		title := strings.Join(strings.Fields(msg.Text), " ")
		title = truncateRunes(title, 60)
		if title != "" {
			sessions, err := r.store.SessionRepo().ListConversation(ctx, msg.Platform, msg.ChannelID, threadID, userID)
			if err == nil {
				for _, s := range sessions {
					if s.AgentSessionID == sessionID {
						if setErr := r.store.SessionRepo().SetTitle(ctx, s.ID, title); setErr != nil {
							slog.Warn("router: set session title failed", "session_id", sessionID, "error", setErr)
						}
						break
					}
				}
			}
		}
	}

	text := msg.Text
	var model *relay.ModelRef
	var attachments []relay.Attachment
	if !strings.HasPrefix(msg.Text, "/") {
		model, err = r.modelForMessage(ctx, msg)
		if err != nil {
			inst.End()
			r.responses.release(key)
			slog.Error("failed to resolve message model; message not sent", "platform", msg.Platform, "channel_id", msg.ChannelID, "user_id", msg.UserID, "error", err)
			r.reply(msg, "⚠️ Unable to resolve model configuration. Message not sent.")
			r.dispatchQueued(key)
			return nil
		}
		attachments = make([]relay.Attachment, len(msg.Attachments))
		for i, a := range msg.Attachments {
			attachments[i] = relay.Attachment{Filename: a.Filename, MimeType: a.MimeType, Data: a.Data}
		}
	}

	if resolution.TakeoverSeed != "" && !resolution.Resumed && !strings.HasPrefix(msg.Text, "/") {
		text = "Last failed webhook delivery in this thread (its agent session is gone; starting fresh from the envelope summary):\n" + resolution.TakeoverSeed + "\n\nOperator message:\n" + text
	}

	_ = msg.ReplyCtx.SendTyping()
	events, err := inst.Client().Events(taskCtx, sessionID)
	if err != nil || events == nil {
		cancel()
		inst.End()
		r.recordHealthError("agent unreachable")
		r.responses.release(key)
		r.reply(msg, "⚠️ Agent unreachable")
		r.dispatchQueued(key)
		return nil
	}

	var skillPlan skills.Plan
	if !strings.HasPrefix(msg.Text, "/") {
		skillPlan = r.planSkills(ctx, msg, inst, sessionID, text, !resolution.Resumed)
		if skillPlan.Notice != "" {
			r.reply(msg, skillPlan.Notice)
		}
	}

	dispatch := func(dispatchCtx context.Context) error {
		if strings.HasPrefix(msg.Text, "/") {
			return inst.Client().RunCommand(dispatchCtx, sessionID, msg.Text)
		}
		if err := inst.Client().SendMessage(dispatchCtx, sessionID, skillPlan.Prefix(text), model, attachments); err != nil {
			return err
		}
		r.skills.Commit(dispatchCtx, sessionID, skillPlan)
		return nil
	}

	var dispatchRun *dispatchRunReport
	if repo, branch, taskID, ok := dispatchSummary(msg); ok {
		dispatchRun = &dispatchRunReport{repo: repo, branch: branch, taskID: taskID, sessionID: sessionID}
		if r.dispatchLifecycle != nil {
			r.dispatchLifecycle.DispatchRunStarted(repo, branch, taskID, sessionID, inst.Workdir())
		}
	}

	go r.runResponse(taskCtx, cancel, key, msg, inst, sessionID, events, dispatch, dispatchRun)
	return nil
}

type dispatchRunReport struct {
	repo      string
	branch    string
	taskID    string
	sessionID string
}

func dispatchSummary(msg channel.IncomingMessage) (string, string, string, bool) {
	if !msg.IsSelfDispatch {
		return "", "", "", false
	}
	return channel.ParseDispatchSummary(msg.Text)
}

func (r *Router) verifyResumedSession(ctx context.Context, msg channel.IncomingMessage, inst AgentInstance, threadID, userID string, resolution relay.SessionResolution, sessionID string) string {
	if resolution.Resumed {
		parked, _, err := r.store.SessionRepo().ParkState(ctx, msg.Platform, msg.ChannelID, threadID, userID)
		if err != nil || !parked {
			return sessionID
		}
		exists, err := inst.Client().SessionExists(ctx, sessionID)
		if err != nil {
			return sessionID
		}
		if exists {
			if err := r.store.SessionRepo().SetActive(ctx, msg.Platform, msg.ChannelID, threadID, userID, sessionID, inst.PID()); err != nil {
				slog.Warn("router: resume clear park failed", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", threadID, "user_id", userID, "session_id", sessionID, "error", err)
			}
			return sessionID
		}
		freshID, err := inst.Client().CreateSession(ctx)
		if err != nil {
			return sessionID
		}
		if err := r.store.SessionRepo().SetActive(ctx, msg.Platform, msg.ChannelID, threadID, userID, freshID, inst.PID()); err != nil {
			return sessionID
		}
		slog.Info("router: parked session unrevivable, fresh session issued", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", threadID, "user_id", userID, "dead_session_id", sessionID, "session_id", freshID)
		r.reply(msg, fmt.Sprintf("⚠️ Previous session %s could not be revived on the agent — continuing on fresh session %s. Earlier context is gone; check /status.", sessionID, freshID))
		return freshID
	}
	if resolution.StoredID != "" {
		r.reply(msg, fmt.Sprintf("⚠️ Previous session %s could not be revived on the agent — continuing on fresh session %s. Earlier context is gone; check /status.", resolution.StoredID, sessionID))
	} else if resolution.TakeoverSeed != "" {
		r.reply(msg, fmt.Sprintf("🆕 No prior session to revive — starting fresh session %s from the thread summary.", sessionID))
	}
	return sessionID
}

func (r *Router) registerDefaults() {
	r.commands["help"] = Command{
		Name:    "help",
		Handler: r.handleHelp,
	}
	r.commands["status"] = Command{
		Name:    "status",
		Handler: r.handleStatus,
	}
	r.commands["health"] = Command{
		Name:    "health",
		Handler: r.handleHealth,
	}
	r.commands["usage"] = Command{
		Name:    "usage",
		Handler: r.handleUsage,
	}
	r.commands["session"] = Command{
		Name:    "session",
		Handler: r.handleSession,
	}
	r.commands["stop"] = Command{
		Name:    "stop",
		Handler: r.handleStop,
	}
	r.commands["steer"] = Command{
		Name:    "steer",
		Handler: r.handleSteer,
	}
	r.commands["compact"] = Command{
		Name:    "compact",
		Handler: r.handleCompact,
	}
	r.commands["undo"] = Command{
		Name:    "undo",
		Handler: r.handleUndo,
	}
	r.commands["redo"] = Command{
		Name:    "redo",
		Handler: r.handleRedo,
	}
	r.commands["reset"] = Command{
		Name:    "reset",
		Handler: r.handleReset,
	}
	r.commands["dir"] = Command{
		Name:    "dir",
		Handler: r.handleDir,
	}
	r.commands["channel"] = Command{
		Name:    "channel",
		Handler: r.handleChannel,
	}
	r.commands["model"] = Command{
		Name:    "model",
		Handler: r.handleModel,
	}
	r.commands["variants"] = Command{
		Name:    "variants",
		Handler: r.handleVariants,
	}
	r.commands["agent"] = Command{
		Name:    "agent",
		Handler: r.handleAgent,
	}
	r.registerPermissionCommand()
	r.commands["schedules"] = Command{
		Name:    "schedules",
		Handler: r.handleSchedules,
	}
	r.commands["loop"] = Command{
		Name:    "loop",
		Handler: r.handleLoop,
	}
	r.commands["loops"] = Command{
		Name:    "loops",
		Handler: r.handleLoops,
	}
	r.commands["skills"] = Command{
		Name:    "skills",
		Handler: r.handleSkills,
	}
	r.commands["webhooks"] = Command{
		Name:    "webhooks",
		Handler: r.handleWebhooks,
	}
	r.commands["connect-repo"] = Command{
		Name:    "connect-repo",
		Handler: r.handleConnectRepo,
	}
	r.commands["inbox"] = Command{
		Name:    "inbox",
		Handler: r.handleInbox,
	}
	r.commands["digest"] = Command{
		Name:    "digest",
		Handler: r.handleDigest,
	}
	for _, c := range operatorThreadCommands {
		r.commands[c.name] = Command{
			Name: c.name,
			Handler: func(ctx context.Context, msg channel.IncomingMessage, args string) (string, error) {
				return r.handleOperatorCommand(ctx, msg, c.name, args)
			},
		}
	}
}

func (r *Router) handleOperatorCommand(ctx context.Context, msg channel.IncomingMessage, name, args string) (string, error) {
	if r.operatorHook == nil {
		return "", safeReplyError("PR commands need the webhook relay — start occa with webhooks configured.", nil)
	}
	reply, handled, err := r.operatorHook(ctx, msg, name, args)
	if err != nil {
		return "", err
	}
	if !handled {
		return "", safeReplyError("Run /"+name+" inside the PR thread.", nil)
	}
	return reply, nil
}

// handleHelp lists OCCA's own commands and, best-effort, the connected
// agent's own commands. An unreachable agent or an empty/error result from
// ListCommands never fails the command — it just omits that section.
func (r *Router) handleHelp(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	text := r.helpText()

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		return text, nil
	}
	defer inst.End()

	commands, err := inst.Client().ListCommands(ctx)
	if err != nil || len(commands) == 0 {
		return text, nil
	}

	text += "\n\nAgent commands:\n"
	for _, c := range commands {
		text += fmt.Sprintf("• /%s — %s\n", c.Name, c.Description)
	}
	return strings.TrimRight(text, "\n"), nil
}

func (r *Router) helpText() string {
	return "OCCA commands:\n" +
		"• /help — show this message\n" +
		"• /status — agent health + session info\n" +
		"• /health — show system health\n" +
		"• /usage [today|7d|session] — token usage and estimated cost\n" +
		"• /session [new|switch <id|#|title>|delete <id>] — manage sessions\n" +
		"• /stop — stop the running response (session kept)\n" +
		"• /steer <direction> — stop and redirect the agent (session kept)\n" +
		"• /compact — compact the current session context\n" +
		"• /undo — undo the last turn (message + file changes)\n" +
		"• /redo — restore a reverted turn\n" +
		"• /dir [path] — view or set working directory (per location)\n" +
		"• /channel [mention|all|thread] — view or set listen mode (per location)\n" +
		"• /model [provider/model-id[@variant]] | <provider> <query> | search <provider> <query> — view, set, or search model (per location)\n" +
		"• /variants [provider/model-id] — list and set model reasoning variants\n" +
		"• /permissions [delete <id>|clear] — list or delete saved always-allow rules\n" +
		"• /schedules [delete <id>] — view or delete scheduled tasks\n" +
		"• /loop every <dur> x<n>|for <dur> <prompt> — repeat a prompt on an interval\n" +
		"• /loops — list active loops in this conversation\n" +
		"• /skills — list the skills this workdir loads\n" +
		"• /inbox — list the PRs that wait on you, with buttons\n" +
		"• /digest — summary of the last 24h (merged, runs, blocked)\n" +
		"• /reset — clear current session and start fresh\n\n" +
		"All other messages and /commands are forwarded to the agent."
}

func (r *Router) handleStatus(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	listenView, listenErr := r.listenModeView(ctx, msg)
	if listenErr != nil {
		return "", fmt.Errorf("router: status listen mode: %w", listenErr)
	}
	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		r.recordHealthError("agent unreachable")
		return "⚠️ Agent unreachable\n" + listenView, nil
	}
	defer inst.End()

	start := time.Now()
	resolver := relay.NewSessionResolver(r.store.SessionRepo(), inst.Client())
	threadID, userID := conversationKey(msg)
	sessionID, err := resolver.Resolve(ctx, msg.Platform, msg.ChannelID, threadID, userID, inst.PID())
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	latency := time.Since(start).Truncate(time.Millisecond)

	var agentLine, modelLine, infoLines string
	if sessInfo, err := inst.Client().GetSession(ctx, sessionID); err != nil {
		slog.Warn("router: status get session failed", "session_id", sessionID, "error", err)
	} else if sessInfo != nil {
		agentName := sessInfo.Agent
		if agentName == "" {
			agentName = "build"
		}
		var agentModel *relay.ModelRef
		if agents, aErr := inst.Client().ListAgents(ctx); aErr == nil {
			for _, a := range agents {
				if a.Name == agentName && a.Model != nil && a.Model.ID != "" {
					agentModel = a.Model
					break
				}
			}
		}
		if agentModel != nil {
			if agentModel.ProviderID != "" {
				agentLine = fmt.Sprintf("\nAgent: %s (%s/%s)", agentName, agentModel.ProviderID, agentModel.ID)
			} else {
				agentLine = fmt.Sprintf("\nAgent: %s (%s)", agentName, agentModel.ID)
			}
		} else {
			agentLine = fmt.Sprintf("\nAgent: %s", agentName)
		}

		resolution, resolveErr := r.resolveModel(ctx, msg)
		if resolveErr != nil {
			slog.Warn("router: status model resolution failed", "error", resolveErr)
		}
		var statusModel *relay.ModelRef
		source := modelSourceDefault
		if resolveErr == nil && resolution.model != nil {
			statusModel = resolution.model
			source = resolution.source
		} else if sessInfo.Model.ProviderID != "" && sessInfo.Model.ID != "" {
			model := sessInfo.Model
			statusModel = &model
		}

		var providerID, modelID, variant string
		if statusModel != nil {
			providerID = statusModel.ProviderID
			modelID = statusModel.ID
			variant = statusModel.Variant
		}
		if providerID != "" && modelID != "" {
			modelName := providerID + "/" + modelID
			if variant != "" {
				modelName += "@" + variant
			}
			modelLine = "\nModel: " + modelName + "\nSource: " + string(source)
		}
		inputK := float64(sessInfo.Tokens.Input) / 1000.0
		cachePart := ""
		if sessInfo.Tokens.CacheRead > 0 {
			cachePart = " · cache read: " + formatMetric(sessInfo.Tokens.CacheRead)
		}
		inputLine := fmt.Sprintf("\nInput: %.1fk tokens (cumulative)%s · cost: $%.2f", inputK, cachePart, sessInfo.Cost)

		// Current-window occupancy is rendered on its own lines, separated from
		// the cumulative Input/cache/cost accounting line. A percentage is only
		// shown for a verified, fresh message-tail source; missing or stale data
		// renders unavailable — never a fabricated number.
		contextLine := ""
		fresh := sessInfo.ContextSource == relay.ContextSourceMessageTail &&
			sessInfo.ContextTokens > 0 &&
			!sessInfo.ContextUpdatedAt.IsZero() &&
			time.Since(sessInfo.ContextUpdatedAt) <= r.contextStaleAfter
		switch {
		case fresh:
			if providerID != "" && modelID != "" {
				if providers, pErr := inst.Client().Providers(ctx); pErr == nil {
					if limit, hasLimit := providers.ContextLimit(providerID, modelID); hasLimit && limit > 0 {
						pct := float64(sessInfo.ContextTokens) * 100 / float64(limit)
						contextLine = fmt.Sprintf("\nContext: %s / %s (%.1f%%)\nContext source: last message-tail usage · updated %s",
							formatMetric(sessInfo.ContextTokens), formatMetric(limit), pct,
							freshnessAge(time.Since(sessInfo.ContextUpdatedAt)))
					}
				}
			}
		default:
			contextLine = "\nContext: unavailable (agent did not expose current-window usage)"
		}
		infoLines = contextLine + inputLine
	}

	uptime := time.Since(r.startedAt).Truncate(time.Second)
	workdir, err := r.effectiveWorkdir(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("router: status workdir: %w", err)
	}

	sessionLine := sessionID
	if sessions, err := r.store.SessionRepo().ListConversation(ctx, msg.Platform, msg.ChannelID, threadID, userID); err == nil {
		for _, s := range sessions {
			if s.Active && s.AgentSessionID == sessionID && s.Title != "" {
				sessionLine = fmt.Sprintf("%s (%s)", s.Title, sessionID)
				break
			}
		}
	}
	parked, _, _ := r.store.SessionRepo().ParkState(ctx, msg.Platform, msg.ChannelID, threadID, userID)
	if parked {
		sessionLine += " (timed out — send a message to resume)"
	}

	status := fmt.Sprintf("✅ Agent connected\nSession: %s%s%s%s\nUptime: %s\nWorkdir: %s\nLatency: %s\n%s",
		sessionLine, agentLine, modelLine, infoLines, uptime, workdir, latency, listenView)
	key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
	if qLen := r.responses.queueDepth(key); qLen > 0 {
		status += fmt.Sprintf("\nQueue: %d message(s)", qLen)
	}
	return status, nil
}

// formatMetric renders a raw token count in a human-friendly k/M suffix
// (e.g. 19400000 -> "19.4M", 12000 -> "12.0k"), used by the /status cache readout.
func formatMetric(n int64) string {
	if n >= 1_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000.0)
	}
	return fmt.Sprintf("%.1fk", float64(n)/1000.0)
}

// freshnessAge renders a duration as a short relative age (e.g. "8s ago",
// "3m ago", "2h ago"), used by the /status context source freshness readout.
func freshnessAge(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	if d < time.Minute {
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	}
	return fmt.Sprintf("%dd ago", int(d.Hours()/24))
}

func relativeAge(createdAt int64) string {
	if createdAt <= 0 {
		return "0m ago"
	}
	d := time.Since(time.Unix(createdAt, 0))
	if d < 0 {
		d = 0
	}
	if d < time.Minute {
		return "0m ago"
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	}
	days := int(d.Hours() / 24)
	return fmt.Sprintf("%dd ago", days)
}

func (r *Router) sessionPickerTotalPages(totalSessions int) int {
	if totalSessions <= 0 {
		return 1
	}
	pages := (totalSessions + r.maxPickerSessions - 1) / r.maxPickerSessions
	if pages > r.maxPickerPages {
		pages = r.maxPickerPages
	}
	return pages
}

func (r *Router) sessionPickerPageBounds(totalSessions, page int) (start int, end int, clampedPage int) {
	totalPages := r.sessionPickerTotalPages(totalSessions)
	clampedPage = page
	if clampedPage < 1 {
		clampedPage = 1
	}
	if clampedPage > totalPages {
		clampedPage = totalPages
	}

	if totalSessions <= 0 {
		return 0, 0, clampedPage
	}

	start = (clampedPage - 1) * r.maxPickerSessions
	if start > totalSessions {
		start = totalSessions
	}
	end = start + r.maxPickerSessions
	if end > totalSessions {
		end = totalSessions
	}
	return start, end, clampedPage
}

func (r *Router) buildSessionPickerPage(ctx context.Context, msg channel.IncomingMessage, page int, headerOverride ...string) (string, []channel.Button, error) {
	threadID, userID := conversationKey(msg)
	sessions, err := r.store.SessionRepo().ListConversation(ctx, msg.Platform, msg.ChannelID, threadID, userID)
	if err != nil {
		return "", nil, fmt.Errorf("session picker: %w", err)
	}
	if len(sessions) == 0 {
		return "No sessions yet.", nil, nil
	}

	totalPages := r.sessionPickerTotalPages(len(sessions))
	start, end, clampedPage := r.sessionPickerPageBounds(len(sessions), page)

	var header string
	if len(headerOverride) > 0 && headerOverride[0] != "" {
		header = headerOverride[0]
	} else {
		header = fmt.Sprintf("Page %d/%d · Sessions", clampedPage, totalPages)
	}

	var sb strings.Builder
	sb.WriteString(header)
	sb.WriteString("\n")

	var buttons []channel.Button
	for i := start; i < end; i++ {
		s := sessions[i]
		num := i + 1
		marker := "  "
		if s.Active {
			marker = "→ "
		}
		label := s.AgentSessionID
		if s.Title != "" {
			label = s.Title
		}
		age := relativeAge(s.CreatedAt)
		fmt.Fprintf(&sb, "%d. %s%s (%s)\n", num, marker, label, age)

		buttons = append(buttons, channel.Button{
			Label: fmt.Sprintf("%d", num),
			Value: "switch:" + s.AgentSessionID,
			Row:   1,
		})
	}

	if clampedPage > 1 {
		buttons = append(buttons, channel.Button{
			Label: "◀️ Prev",
			Value: fmt.Sprintf("spage:%d", clampedPage-1),
			Row:   2,
		})
	}
	if clampedPage < totalPages {
		buttons = append(buttons, channel.Button{
			Label: "Next ▶️",
			Value: fmt.Sprintf("spage:%d", clampedPage+1),
			Row:   2,
		})
	}

	text := strings.TrimRight(sb.String(), "\n")
	return text, buttons, nil
}

func (r *Router) renderSessionPickerPage(ctx context.Context, msg channel.IncomingMessage, page int, headerOverride ...string) (string, error) {
	text, buttons, err := r.buildSessionPickerPage(ctx, msg, page, headerOverride...)
	if err != nil {
		return "", err
	}
	if msg.ReplyCtx != nil {
		if _, err := msg.ReplyCtx.SendWithButtons(text, buttons); err != nil {
			return "", err
		}
		return "", errReplied
	}
	return text, nil
}

func (r *Router) renderSessionPicker(ctx context.Context, msg channel.IncomingMessage, headerOverride ...string) (string, error) {
	return r.renderSessionPickerPage(ctx, msg, 1, headerOverride...)
}

func (r *Router) switchSession(ctx context.Context, msg channel.IncomingMessage, targetSession *store.Session) (string, error) {
	threadID, userID := conversationKey(msg)
	key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
	r.responses.cancelResponse(key)
	drained := r.responses.drain(key)

	if err := r.store.SessionRepo().SetActive(ctx, msg.Platform, msg.ChannelID, threadID, userID, targetSession.AgentSessionID, 0); err != nil {
		return "", fmt.Errorf("session switch: %w", err)
	}

	var reply string
	if targetSession.Title != "" {
		reply = fmt.Sprintf("✅ Switched to %s (%s)", targetSession.Title, targetSession.AgentSessionID)
	} else {
		reply = fmt.Sprintf("✅ Switched to: %s", targetSession.AgentSessionID)
	}

	if len(drained) > 0 {
		reply += fmt.Sprintf("\nCleared %d queued message(s) from the previous session.", len(drained))
	}
	return reply, nil
}

func (r *Router) handleSwitchCallback(ctx context.Context, msg channel.IncomingMessage) error {
	targetID := strings.TrimPrefix(msg.CallbackData, "switch:")
	threadID, userID := conversationKey(msg)
	sessions, err := r.store.SessionRepo().ListConversation(ctx, msg.Platform, msg.ChannelID, threadID, userID)
	if err != nil {
		if msg.ReplyCtx != nil && msg.CallbackRef != nil {
			return msg.ReplyCtx.EditWithButtons(msg.CallbackRef, "Session not found.", nil)
		}
		return nil
	}
	var targetSession *store.Session
	for i := range sessions {
		if sessions[i].AgentSessionID == targetID {
			targetSession = &sessions[i]
			break
		}
	}
	if targetSession == nil {
		if msg.ReplyCtx != nil && msg.CallbackRef != nil {
			return msg.ReplyCtx.EditWithButtons(msg.CallbackRef, "Session not found.", nil)
		}
		r.reply(msg, "Session not found.")
		return nil
	}

	replyText, err := r.switchSession(ctx, msg, targetSession)
	if err != nil {
		return err
	}

	if msg.ReplyCtx != nil && msg.CallbackRef != nil {
		return msg.ReplyCtx.EditWithButtons(msg.CallbackRef, replyText, nil)
	}
	r.reply(msg, replyText)
	return nil
}

func (r *Router) handleSessionPageCallback(ctx context.Context, msg channel.IncomingMessage) error {
	pageStr := strings.TrimPrefix(msg.CallbackData, "spage:")
	page, err := strconv.Atoi(pageStr)
	if err != nil {
		page = 1
	}

	text, buttons, err := r.buildSessionPickerPage(ctx, msg, page)
	if err != nil {
		if msg.ReplyCtx != nil && msg.CallbackRef != nil {
			return msg.ReplyCtx.EditWithButtons(msg.CallbackRef, "Error loading sessions.", nil)
		}
		return err
	}

	if msg.ReplyCtx != nil && msg.CallbackRef != nil {
		return msg.ReplyCtx.EditWithButtons(msg.CallbackRef, text, buttons)
	}
	r.reply(msg, text)
	return nil
}

func (r *Router) handleSession(ctx context.Context, msg channel.IncomingMessage, args string) (string, error) {
	parts := strings.Fields(args)
	if len(parts) == 0 {
		return r.renderSessionPicker(ctx, msg)
	}

	sub := parts[0]
	if page, err := strconv.Atoi(sub); err == nil && page >= 1 {
		return r.renderSessionPickerPage(ctx, msg, page)
	}

	switch sub {
	case "new":
		threadID, userID := conversationKey(msg)
		key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
		r.responses.cancelResponse(key)
		r.responses.drain(key)

		inst, err := r.clientFor(ctx, msg)
		if err != nil {
			return "⚠️ Agent unreachable", nil
		}
		defer inst.End()
		sessionID, err := inst.Client().CreateSession(ctx)
		if err != nil {
			return "⚠️ Agent unreachable", nil
		}
		r.applyAgentDefault(ctx, msg, inst, sessionID)
		if err := r.store.SessionRepo().SetActive(ctx, msg.Platform, msg.ChannelID, threadID, userID, sessionID, inst.PID()); err != nil {
			return "", fmt.Errorf("session new: %w", err)
		}
		slog.Info("session created by operator", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", threadID, "user_id", msg.UserID, "session_id", sessionID)
		return fmt.Sprintf("✅ New session: %s", sessionID), nil

	case "switch":
		if len(parts) < 2 {
			return "Usage: /session switch <id|#|title>", nil
		}
		target := strings.Join(parts[1:], " ")
		threadID, userID := conversationKey(msg)
		sessions, err := r.store.SessionRepo().ListConversation(ctx, msg.Platform, msg.ChannelID, threadID, userID)
		if err != nil {
			return "", fmt.Errorf("session switch: %w", err)
		}

		var matched *store.Session
		for i := range sessions {
			if sessions[i].AgentSessionID == target {
				matched = &sessions[i]
				break
			}
		}

		if matched == nil {
			if num, err := strconv.Atoi(target); err == nil && num >= 1 {
				maxBrowsable := len(sessions)
				if maxBrowsable > r.maxPickerPages*r.maxPickerSessions {
					maxBrowsable = r.maxPickerPages * r.maxPickerSessions
				}
				if num <= maxBrowsable {
					matched = &sessions[num-1]
				}
			}
		}

		if matched == nil {
			lowerTarget := strings.ToLower(target)
			var titleMatches []store.Session
			for _, s := range sessions {
				if s.Title != "" && strings.Contains(strings.ToLower(s.Title), lowerTarget) {
					titleMatches = append(titleMatches, s)
				}
			}
			if len(titleMatches) == 1 {
				matched = &titleMatches[0]
			} else if len(titleMatches) > 1 {
				header := fmt.Sprintf("Multiple sessions match %q — pick one:", target)
				return r.renderSessionPicker(ctx, msg, header)
			}
		}

		if matched == nil {
			return "Session not found.", nil
		}

		return r.switchSession(ctx, msg, matched)

	case "delete":
		if len(parts) < 2 {
			return "Usage: /session delete <id>", nil
		}
		target := parts[1]
		threadID, userID := conversationKey(msg)
		sessions, err := r.store.SessionRepo().ListConversation(ctx, msg.Platform, msg.ChannelID, threadID, userID)
		if err != nil {
			return "", fmt.Errorf("session delete: %w", err)
		}
		for _, s := range sessions {
			if s.AgentSessionID == target {
				if err := r.store.SessionRepo().Delete(ctx, s.ID); err != nil {
					return "", fmt.Errorf("session delete: %w", err)
				}
				return fmt.Sprintf("✅ Deleted: %s", target), nil
			}
		}
		return "Session not found.", nil

	default:
		return "Usage: /session [new|switch <id|#|title>|delete <id>]", nil
	}
}

func (r *Router) handleReset(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	threadID, userID := conversationKey(msg)
	key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
	r.responses.cancelResponse(key)
	r.responses.drain(key)
	r.cancelLoops(msg)

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	defer inst.End()

	sessionID, err := inst.Client().CreateSession(ctx)
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	r.applyAgentDefault(ctx, msg, inst, sessionID)
	if err := r.store.SessionRepo().SetActive(ctx, msg.Platform, msg.ChannelID, threadID, userID, sessionID, inst.PID()); err != nil {
		return "", fmt.Errorf("reset: %w", err)
	}
	slog.Info("session reset by operator", "platform", msg.Platform, "channel_id", msg.ChannelID, "thread_id", threadID, "user_id", msg.UserID, "session_id", sessionID)
	return fmt.Sprintf("✅ Session reset. New session: %s", sessionID), nil
}

func (r *Router) resolveActiveSession(ctx context.Context, msg channel.IncomingMessage) (string, error) {
	threadID, userID := conversationKey(msg)
	sessionID, _, err := r.store.SessionRepo().Active(ctx, msg.Platform, msg.ChannelID, threadID, userID)
	return sessionID, err
}

func (r *Router) handleStop(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	threadID, userID := conversationKey(msg)
	key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
	r.responses.cancelResponse(key)
	r.responses.cancelMatching(msg.Platform, msg.ChannelID, threadID, userID)

	sessionID, err := r.resolveActiveSession(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("stop: %w", err)
	}
	if sessionID == "" && strings.HasPrefix(msg.CallbackData, "stop:") {
		sessionID = strings.TrimPrefix(msg.CallbackData, "stop:")
	}
	if sessionID == "" {
		return "✅ Nothing running to stop (no active session).", nil
	}

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	defer inst.End()

	if err := inst.Client().AbortSession(ctx, sessionID); err != nil {
		if errors.Is(err, relay.ErrNotFound) {
			slog.Warn("stop abort: session not found on agent", "session_id", sessionID, "error", err)
			return "✅ Stopped. Your conversation is kept — send a message to continue.", nil
		}
		return "", fmt.Errorf("stop abort: %w", err)
	}
	return "✅ Stopped. Your conversation is kept — send a message to continue.", nil
}

func (r *Router) handleStopCallback(ctx context.Context, msg channel.IncomingMessage) error {
	replyText, err := r.handleStop(ctx, msg, "")
	if err != nil {
		slog.Warn("stop callback failed", "error", err)
	}
	if replyText == "" {
		replyText = "✅ Stopped. Your conversation is kept — send a message to continue."
	}
	if msg.ReplyCtx != nil && msg.CallbackRef != nil {
		return msg.ReplyCtx.EditWithButtons(msg.CallbackRef, replyText, nil)
	}
	r.reply(msg, replyText)
	return nil
}

func (r *Router) handleSteer(ctx context.Context, msg channel.IncomingMessage, args string) (string, error) {
	direction := strings.TrimSpace(args)
	if direction == "" {
		return "Usage: /steer <direction>", nil
	}

	threadID, userID := conversationKey(msg)
	key := responseKey{platform: msg.Platform, channelID: msg.ChannelID, threadID: threadID, userID: userID}
	r.responses.cancelResponse(key)

	sessionID, err := r.resolveActiveSession(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("steer: %w", err)
	}

	if sessionID != "" {
		inst, err := r.clientFor(ctx, msg)
		if err != nil {
			return "⚠️ Agent unreachable", nil
		}
		if err := inst.Client().AbortSession(ctx, sessionID); err != nil {
			slog.Warn("steer abort failed", "session_id", sessionID, "error", err)
		}
		inst.End()
	}

	prompt := direction
	if sessionID != "" {
		prompt = "New direction (previous task cancelled): " + direction
	}

	steerMsg := msg
	steerMsg.Text = prompt
	if err := r.passthrough(ctx, steerMsg); err != nil {
		return "", fmt.Errorf("steer: %w", err)
	}
	return "", errReplied
}

func (r *Router) handleCompact(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	sessionID, err := r.resolveActiveSession(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("compact: %w", err)
	}
	if sessionID == "" {
		return "⚠️ No active session to compact — start a conversation first.", nil
	}

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	defer inst.End()

	var providerID, modelID string
	sessInfo, err := inst.Client().GetSession(ctx, sessionID)
	if err == nil && sessInfo != nil && sessInfo.Model.ProviderID != "" && sessInfo.Model.ID != "" {
		providerID = sessInfo.Model.ProviderID
		modelID = sessInfo.Model.ID
	} else {
		effModel, effErr := r.modelForMessage(ctx, msg)
		if effErr == nil && effModel != nil {
			providerID = effModel.ProviderID
			modelID = effModel.ID
		}
	}

	if providerID == "" || modelID == "" {
		return "⚠️ Unable to resolve model configuration for compact.", nil
	}

	if err := inst.Client().SummarizeSession(ctx, sessionID, providerID, modelID); err != nil {
		return fmt.Sprintf("⚠️ Failed to compact session: %v", err), nil
	}
	return "✅ Session compacted — context summarized.", nil
}

func (r *Router) handleUndo(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	sessionID, err := r.resolveActiveSession(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("undo: %w", err)
	}
	if sessionID == "" {
		return "⚠️ Nothing to undo (no active session).", nil
	}

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	defer inst.End()

	messages, err := inst.Client().ListMessages(ctx, sessionID)
	if err != nil {
		return fmt.Sprintf("⚠️ Failed to list messages: %v", err), nil
	}

	var lastUserMsg *relay.MessageInfo
	for i := range messages {
		if messages[i].Role == "user" {
			if lastUserMsg == nil || messages[i].Created >= lastUserMsg.Created {
				lastUserMsg = &messages[i]
			}
		}
	}
	if lastUserMsg == nil {
		return "⚠️ Nothing to undo yet.", nil
	}

	if err := inst.Client().RevertMessage(ctx, sessionID, lastUserMsg.ID); err != nil {
		return fmt.Sprintf("⚠️ Failed to undo last turn: %v", err), nil
	}
	return "✅ Last turn undone (message + file changes reverted).", nil
}

func (r *Router) handleRedo(ctx context.Context, msg channel.IncomingMessage, _ string) (string, error) {
	sessionID, err := r.resolveActiveSession(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("redo: %w", err)
	}
	if sessionID == "" {
		return "⚠️ No active session — start a conversation first.", nil
	}

	inst, err := r.clientFor(ctx, msg)
	if err != nil {
		return "⚠️ Agent unreachable", nil
	}
	defer inst.End()

	if err := inst.Client().UnrevertSession(ctx, sessionID); err != nil {
		return fmt.Sprintf("⚠️ Failed to restore turn: %v", err), nil
	}
	return "✅ Reverted turns restored.", nil
}
