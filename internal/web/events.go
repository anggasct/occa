package web

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/anggasct/occa/internal/webhook"
)

const (
	sseHeartbeatEvery = 15 * time.Second
	ssePollEvery      = 2 * time.Second
	sseBuffer         = 16
)

type serverEvent struct {
	id   uint64
	name string
	data any
}

type eventBroker struct {
	mu   sync.Mutex
	next uint64
	seq  uint64
	subs map[uint64]chan serverEvent
}

func newEventBroker() *eventBroker {
	return &eventBroker{subs: make(map[uint64]chan serverEvent)}
}

func (b *eventBroker) nextID() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.next++
	return b.next
}

func (b *eventBroker) subscribe() (uint64, <-chan serverEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	ch := make(chan serverEvent, sseBuffer)
	b.subs[b.seq] = ch
	return b.seq, ch
}

func (b *eventBroker) unsubscribe(id uint64) {
	b.mu.Lock()
	if ch, ok := b.subs[id]; ok {
		delete(b.subs, id)
		close(ch)
	}
	b.mu.Unlock()
}

func (b *eventBroker) publish(name string, data any) {
	b.mu.Lock()
	b.next++
	ev := serverEvent{id: b.next, name: name, data: data}
	for id, ch := range b.subs {
		select {
		case ch <- ev:
		default:
			delete(b.subs, id)
			close(ch)
		}
	}
	b.mu.Unlock()
}

func (s *Server) PublishActionOutcome(outcome webhook.ActionOutcome) {
	result := outcome.Result
	if result == "" {
		if outcome.Accepted {
			result = "accepted"
		} else {
			result = "refused"
		}
	}
	s.events.publish("action.result", actionResultResponse{
		ActionID: outcome.ActionID,
		Action:   outcome.Action,
		Actor:    outcome.Actor,
		Result:   result,
		Code:     outcome.Code,
		Sentence: outcome.Sentence,
	})
}

type snapshotPayload struct {
	Rows []inboxRowDTO `json:"rows"`
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.resolveAuth(r); !ok {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "Authentication required.", "")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "internal", "Event stream is unavailable.", "")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("Connection", "keep-alive")

	subID, events := s.events.subscribe()
	defer s.events.unsubscribe(subID)

	rows, _, err := s.control.ListInbox(r.Context(), "", maxInboxLimit, "")
	if err != nil {
		rows = nil
	}
	dtos := inboxDTOs(rows)
	known := make(map[string]inboxRowDTO, len(dtos))
	for _, row := range dtos {
		known[row.WorkItemID] = row
	}
	if err := writeSSE(w, flusher, serverEvent{id: s.events.nextID(), name: "snapshot", data: snapshotPayload{Rows: dtos}}); err != nil {
		return
	}

	heartbeat := time.NewTicker(sseHeartbeatEvery)
	defer heartbeat.Stop()
	poll := time.NewTicker(s.pollEvery)
	defer poll.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			if err := writeSSE(w, flusher, ev); err != nil {
				return
			}
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-poll.C:
			rows, _, err := s.control.ListInbox(r.Context(), "", maxInboxLimit, "")
			if err != nil {
				continue
			}
			seen := make(map[string]bool, len(rows))
			for _, row := range rows {
				dto := toInboxRow(row)
				seen[dto.WorkItemID] = true
				previous, existed := known[dto.WorkItemID]
				if existed && sameRowState(previous, dto) {
					continue
				}
				name := "item.updated"
				if existed && stageRowChanged(previous, dto) {
					name = "stage_run.updated"
				}
				known[dto.WorkItemID] = dto
				if err := writeSSE(w, flusher, serverEvent{id: s.events.nextID(), name: name, data: dto}); err != nil {
					return
				}
			}
			for id := range known {
				if !seen[id] {
					delete(known, id)
				}
			}
		}
	}
}

func inboxDTOs(rows []webhook.InboxRow) []inboxRowDTO {
	out := make([]inboxRowDTO, 0, len(rows))
	for _, row := range rows {
		out = append(out, toInboxRow(row))
	}
	return out
}

func sameRowState(a, b inboxRowDTO) bool {
	a.AgeSeconds, b.AgeSeconds = 0, 0
	return a == b
}

func stageRowChanged(a, b inboxRowDTO) bool {
	return a.Stage != b.Stage || a.Attempt != b.Attempt || a.State != b.State ||
		a.BlockerCode != b.BlockerCode || a.BlockerSentence != b.BlockerSentence
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, ev serverEvent) error {
	payload, err := json.Marshal(ev.data)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.id, ev.name, payload); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}
