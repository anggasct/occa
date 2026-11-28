package router

import (
	"context"
	"strings"
	"testing"

	"github.com/anggasct/occa/internal/channel"
	"github.com/anggasct/occa/internal/webhook"
)

// A slash command the router does not register never reaches handleCommand:
// it is forwarded to the agent as an ordinary message. So every chat command
// the action catalog defines has to be registered, and offered in the menu.
func TestOperatorCommandsRouteEveryChatActionCommand(t *testing.T) {
	r, _, reply := newTestRouter()
	got := map[string]string{}
	r.SetOperatorCommandHook(func(_ context.Context, _ channel.IncomingMessage, name, args string) (string, bool, error) {
		got[name] = args
		return "handled " + name, true, nil
	})
	for _, cmd := range webhook.ChatActionCommands() {
		m := msg("/"+cmd+" because", reply)
		m.ThreadID = "thread-1"
		m.IsThread = true
		if err := r.Route(context.Background(), m); err != nil {
			t.Fatalf("route /%s: %v", cmd, err)
		}
		if got[cmd] != "because" {
			t.Fatalf("/%s did not reach the operator hook with its arguments (hook saw %q)", cmd, got[cmd])
		}
	}
	inMenu := map[string]bool{}
	for _, c := range r.MenuCommands() {
		inMenu[c.Alias] = true
	}
	for _, cmd := range webhook.ChatActionCommands() {
		if !inMenu[cmd] {
			t.Fatalf("native menu is missing /%s", cmd)
		}
	}
}

func TestSanitizedChatActionNamesRoute(t *testing.T) {
	r, _, reply := newTestRouter()
	got := map[string]string{}
	r.SetOperatorCommandHook(func(_ context.Context, _ channel.IncomingMessage, name, args string) (string, bool, error) {
		// The real hook knows canonical names only and declines the rest, as
		// the catalog does for an underscored alias.
		if name != strings.ReplaceAll(name, "_", "-") {
			return "", false, nil
		}
		got[name] = args
		return "handled", true, nil
	})
	for text, want := range map[string]string{"/re_review now": "re-review", "/fix_ci now": "fix-ci", "/merge_now now": "merge-now"} {
		m := msg(text, reply)
		m.ThreadID = "thread-1"
		m.IsThread = true
		if err := r.Route(context.Background(), m); err != nil {
			t.Fatalf("route %s: %v", text, err)
		}
		if got[want] != "now" {
			t.Fatalf("%s did not reach the operator hook as %q with its arguments", text, want)
		}
	}
}

// handleCommand offers every OCCA command to the operator hook first, so the
// catalog, not the router, decides what /stop means: as long as neither the
// catalog's chat commands nor the operator list claim it, /stop stays the
// session stop.
func TestStopStaysTheSessionCommand(t *testing.T) {
	r, _, reply := newTestRouter()
	r.SetOperatorCommandHook(func(_ context.Context, _ channel.IncomingMessage, name, args string) (string, bool, error) {
		return "", false, nil
	})
	if err := r.Route(context.Background(), msg("/stop", reply)); err != nil {
		t.Fatalf("route /stop: %v", err)
	}
	if _, ok := r.commands["stop"]; !ok {
		t.Fatal("/stop must stay registered")
	}
	for _, c := range operatorThreadCommands {
		if c.name == "stop" {
			t.Fatal("stop must not be an operator thread command")
		}
	}
	for _, cmd := range webhook.ChatActionCommands() {
		if cmd == "stop" {
			t.Fatal("the action catalog must not claim /stop")
		}
	}
}
