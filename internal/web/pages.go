package web

import (
	"bytes"
	"embed"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/anggasct/occa/internal/webhook"
)

//go:embed templates/*.html static/app.css static/app.js
var templateFS embed.FS

type pageData struct {
	Title        string
	CSRF         string
	Error        string
	Rows         []inboxRowDTO
	RunningCount int
	Detail       *workItemDetailResponse
	Sheet        *actionSheetView
	Board        []boardColumn
	Activity     []webhook.ActivityEntry
	Links        itemLinks
}

type actionSheetView struct {
	Action          string
	Reason          string
	RequiresReason  bool
	RequiresConfirm bool
	ConfirmValue    string
	Profile         bool
	Mode            bool
}

type boardColumn struct {
	Stage string
	Rows  []inboxRowDTO
}

type itemLinks struct {
	PR   string
	Spec string
}

func parsePageTemplates() *template.Template {
	funcs := template.FuncMap{
		"age":       formatAge,
		"timestamp": formatTimestamp,
		"stateClass": func(s string) string {
			return strings.NewReplacer("_", "-", " ", "-").Replace(strings.ToLower(s))
		},
	}
	return template.Must(template.New("pages").Funcs(funcs).ParseFS(templateFS, "templates/*.html"))
}

func formatAge(seconds int64) string {
	if seconds < 60 {
		return "just now"
	}
	minutes := seconds / 60
	if minutes < 60 {
		return fmt.Sprintf("%dm", minutes)
	}
	hours := minutes / 60
	if hours < 48 {
		return fmt.Sprintf("%dh", hours)
	}
	return fmt.Sprintf("%dd", hours/24)
}

func formatTimestamp(unix int64) string {
	if unix == 0 {
		return "—"
	}
	return time.Unix(unix, 0).Format("Jan 2 15:04")
}

func (s *Server) renderPage(w http.ResponseWriter, status int, name string, data pageData) {
	var body bytes.Buffer
	if err := s.templates.ExecuteTemplate(&body, name, data); err != nil {
		slog.Error("web: render page", "template", name, "error", err)
		http.Error(w, "Page could not be rendered.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; base-uri 'none'; form-action 'self'")
	w.WriteHeader(status)
	_, _ = w.Write(body.Bytes())
}

func (s *Server) pageAuth(w http.ResponseWriter, r *http.Request) (string, bool) {
	sess, ok := s.resolveAuth(r)
	if !ok {
		s.renderPage(w, http.StatusUnauthorized, "pair", pageData{Title: "Pair operator device"})
		return "", false
	}
	if sess == nil {
		return "", true
	}
	return sess.csrf, true
}

func (s *Server) handleStatic(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.resolveAuth(r); !ok {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "Authentication required.", "")
		return
	}
	name := r.PathValue("file")
	if name != "app.css" && name != "app.js" {
		http.NotFound(w, r)
		return
	}
	content, err := templateFS.ReadFile("static/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	if name == "app.css" {
		w.Header().Set("Content-Type", "text/css; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
	}
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(content)
}

func (s *Server) handleInboxPage(w http.ResponseWriter, r *http.Request) {
	csrf, ok := s.pageAuth(w, r)
	if !ok {
		return
	}
	rows, _, err := s.control.ListInbox(r.Context(), r.URL.Query().Get("repo"), maxInboxLimit, "")
	if err != nil {
		slog.Error("web: inbox page", "error", err)
		s.renderPage(w, http.StatusInternalServerError, "error", pageData{Title: "Inbox", CSRF: csrf, Error: "Inbox could not be loaded."})
		return
	}
	dtos := inboxDTOs(rows)
	running := 0
	for _, row := range dtos {
		if row.State == "running" || row.State == "pending" {
			running++
		}
	}
	s.renderPage(w, http.StatusOK, "inbox", pageData{
		Title: "Needs you", CSRF: csrf, Rows: dtos, RunningCount: running,
	})
}

func (s *Server) handleWorkItemPage(w http.ResponseWriter, r *http.Request) {
	csrf, ok := s.pageAuth(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	detail, err := s.control.GetWorkItemDetail(r.Context(), id)
	if err != nil {
		slog.Error("web: item page", "error", err)
		s.renderPage(w, http.StatusInternalServerError, "error", pageData{Title: "Work item", CSRF: csrf, Error: "Work item could not be loaded."})
		return
	}
	if detail == nil {
		s.renderPage(w, http.StatusNotFound, "error", pageData{Title: "Work item", CSRF: csrf, Error: "Work item not found."})
		return
	}
	resp := toDetailResponse(detail)
	data := pageData{
		Title: id, CSRF: csrf, Detail: &resp, Links: linksForItem(resp.Item),
	}
	if act := r.URL.Query().Get("act"); act != "" && slices.Contains(resp.Actions, act) {
		data.Sheet = sheetForAction(act, &resp)
	}
	s.renderPage(w, http.StatusOK, "item", data)
}

func (s *Server) handleBoardPage(w http.ResponseWriter, r *http.Request) {
	csrf, ok := s.pageAuth(w, r)
	if !ok {
		return
	}
	rows, _, err := s.control.ListInbox(r.Context(), "", maxInboxLimit, "")
	if err != nil {
		slog.Error("web: board page", "error", err)
		s.renderPage(w, http.StatusInternalServerError, "error", pageData{Title: "Board", CSRF: csrf, Error: "Board could not be loaded."})
		return
	}
	order := []string{"dispatch", "review", "fix", "merge"}
	byStage := make(map[string][]inboxRowDTO)
	for _, row := range rows {
		dto := toInboxRow(row)
		byStage[dto.Stage] = append(byStage[dto.Stage], dto)
		if !slices.Contains(order, dto.Stage) {
			order = append(order, dto.Stage)
		}
	}
	columns := make([]boardColumn, 0, len(order))
	for _, stage := range order {
		columns = append(columns, boardColumn{Stage: stage, Rows: byStage[stage]})
	}
	s.renderPage(w, http.StatusOK, "board", pageData{Title: "Board", CSRF: csrf, Board: columns})
}

func (s *Server) handleActivityPage(w http.ResponseWriter, r *http.Request) {
	csrf, ok := s.pageAuth(w, r)
	if !ok {
		return
	}
	entries, err := s.control.ListActivity(r.Context(), 100)
	if err != nil {
		slog.Error("web: activity page", "error", err)
		s.renderPage(w, http.StatusInternalServerError, "error", pageData{Title: "Activity", CSRF: csrf, Error: "Activity could not be loaded."})
		return
	}
	s.renderPage(w, http.StatusOK, "activity", pageData{Title: "Activity", CSRF: csrf, Activity: entries})
}

func sheetForAction(action string, detail *workItemDetailResponse) *actionSheetView {
	sheet := &actionSheetView{Action: action}
	var latest *stageRunDTO
	if len(detail.Stages) > 0 {
		latest = &detail.Stages[len(detail.Stages)-1]
	}
	switch action {
	case webhook.ActionRetry:
		if latest != nil && latest.ManualRetryCount >= 3 {
			sheet.RequiresReason = true
		}
	case webhook.ActionReject, webhook.ActionSkipStage, webhook.ActionMergeNow, webhook.ActionCleanWorkspace:
		sheet.RequiresReason = true
	}
	if sheet.RequiresReason {
		if latest != nil {
			sheet.Reason = strings.TrimSpace(latest.BlockerDetail)
			if sheet.Reason == "" && latest.BlockerCode != "" {
				sheet.Reason = "Operator decision after " + latest.BlockerCode + "."
			}
		}
		if sheet.Reason == "" {
			sheet.Reason = "Operator decision."
		}
	}
	if action == webhook.ActionMergeNow {
		sheet.RequiresConfirm = true
		sheet.ConfirmValue = detail.Item.ID
	}
	if action == webhook.ActionRetryWith {
		sheet.Profile = true
	}
	if action == webhook.ActionCleanWorkspace {
		sheet.Mode = true
	}
	return sheet
}

func linksForItem(item workItemDTO) itemLinks {
	var links itemLinks
	if item.Kind == "pull_request" {
		if repo, number, ok := splitItemID(item.ID); ok {
			links.PR = "https://github.com/" + repo + "/pull/" + strconv.Itoa(number)
		}
	}
	if repo, number, ok := splitSpecRef(item.SpecRef); ok {
		links.Spec = "https://github.com/" + repo + "/issues/" + strconv.Itoa(number)
	}
	return links
}

func splitItemID(id string) (string, int, bool) {
	repo, num, ok := strings.Cut(id, "#")
	if !ok || !strings.Contains(repo, "/") {
		return "", 0, false
	}
	n, err := strconv.Atoi(num)
	return repo, n, err == nil
}

func splitSpecRef(ref string) (string, int, bool) {
	repo, num, ok := strings.Cut(strings.TrimPrefix(ref, "issue:"), "#")
	if !ok || !strings.Contains(repo, "/") {
		return "", 0, false
	}
	n, err := strconv.Atoi(num)
	return repo, n, err == nil
}
