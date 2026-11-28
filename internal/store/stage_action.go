package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

type ActionRequest struct {
	ID             int64
	WorkItemID     string
	StageRunID     int64
	Action         string
	Actor          string
	Reason         string
	IdempotencyKey string
	Result         string
	Code           string
	Sentence       string
	Detail         string
	CreatedAt      int64
}

func addActionResultColumns(_ *SQLiteStore, tx *sql.Tx) error {
	var have int
	if err := tx.QueryRow(
		`SELECT COUNT(*) FROM pragma_table_info('action_request') WHERE name = 'code'`,
	).Scan(&have); err != nil {
		return fmt.Errorf("store: migrate action result columns: %w", err)
	}
	if have > 0 {
		return nil
	}
	for _, ddl := range []string{
		`ALTER TABLE action_request ADD COLUMN code TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE action_request ADD COLUMN sentence TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE action_request ADD COLUMN detail TEXT NOT NULL DEFAULT '';`,
	} {
		if _, err := tx.Exec(ddl); err != nil {
			return fmt.Errorf("store: migrate action result columns: %w", err)
		}
	}
	return nil
}

// RecordAction inserts an action request. A replay of the same idempotency
// key returns the stored row with replayed=true so the caller never fires
// the effect twice.
func (r *sqliteStageRepo) RecordAction(ctx context.Context, req ActionRequest) (ActionRequest, bool, error) {
	res, err := r.db.ExecContext(ctx,
		`INSERT INTO action_request (work_item_id, stage_run_id, action, actor, reason, idempotency_key, result, code, sentence, detail, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		req.WorkItemID, req.StageRunID, req.Action, req.Actor, req.Reason, req.IdempotencyKey,
		req.Result, req.Code, req.Sentence, req.Detail, time.Now().Unix(),
	)
	if err != nil {
		return ActionRequest{}, false, fmt.Errorf("store: action record: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return ActionRequest{}, false, fmt.Errorf("store: action record rows: %w", err)
	}
	if n == 1 {
		id, err := res.LastInsertId()
		if err != nil {
			return ActionRequest{}, false, fmt.Errorf("store: action record id: %w", err)
		}
		req.ID = id
		return req, false, nil
	}
	stored, err := r.getActionByKey(ctx, req.IdempotencyKey)
	if err != nil {
		return ActionRequest{}, false, fmt.Errorf("store: action replay lookup: %w", err)
	}
	return *stored, true, nil
}

func (r *sqliteStageRepo) getActionByKey(ctx context.Context, key string) (*ActionRequest, error) {
	var a ActionRequest
	err := r.db.QueryRowContext(ctx,
		`SELECT id, work_item_id, stage_run_id, action, actor, reason, idempotency_key, result, code, sentence, detail, created_at
		 FROM action_request WHERE idempotency_key = ?`, key,
	).Scan(&a.ID, &a.WorkItemID, &a.StageRunID, &a.Action, &a.Actor, &a.Reason, &a.IdempotencyKey, &a.Result, &a.Code, &a.Sentence, &a.Detail, &a.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: action key %s: %w", key, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: action by key: %w", err)
	}
	return &a, nil
}

func (r *sqliteStageRepo) GetActionByKey(ctx context.Context, key string) (*ActionRequest, error) {
	return r.getActionByKey(ctx, key)
}

func (r *sqliteStageRepo) GetAction(ctx context.Context, id int64) (*ActionRequest, error) {
	var a ActionRequest
	err := r.db.QueryRowContext(ctx,
		`SELECT id, work_item_id, stage_run_id, action, actor, reason, idempotency_key, result, code, sentence, detail, created_at
		 FROM action_request WHERE id = ?`, id,
	).Scan(&a.ID, &a.WorkItemID, &a.StageRunID, &a.Action, &a.Actor, &a.Reason, &a.IdempotencyKey, &a.Result, &a.Code, &a.Sentence, &a.Detail, &a.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: action %d: %w", id, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: action get: %w", err)
	}
	return &a, nil
}

// ListActions returns a work item's action requests, newest first.
func (r *sqliteStageRepo) ListActions(ctx context.Context, workItemID string) ([]ActionRequest, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT id, work_item_id, stage_run_id, action, actor, reason, idempotency_key, result, code, sentence, detail, created_at
		 FROM action_request WHERE work_item_id = ? ORDER BY id DESC`, workItemID)
	if err != nil {
		return nil, fmt.Errorf("store: action list: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []ActionRequest
	for rows.Next() {
		var a ActionRequest
		if err := rows.Scan(&a.ID, &a.WorkItemID, &a.StageRunID, &a.Action, &a.Actor, &a.Reason, &a.IdempotencyKey, &a.Result, &a.Code, &a.Sentence, &a.Detail, &a.CreatedAt); err != nil {
			return nil, fmt.Errorf("store: action list scan: %w", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: action list rows: %w", err)
	}
	return out, nil
}

func (r *sqliteStageRepo) ListRecentActions(ctx context.Context, limit int) ([]ActionRequest, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := r.db.QueryContext(ctx,
		`SELECT id, work_item_id, stage_run_id, action, actor, reason, idempotency_key, result, code, sentence, detail, created_at
		 FROM action_request ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("store: recent action list: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []ActionRequest
	for rows.Next() {
		var a ActionRequest
		if err := rows.Scan(&a.ID, &a.WorkItemID, &a.StageRunID, &a.Action, &a.Actor, &a.Reason, &a.IdempotencyKey, &a.Result, &a.Code, &a.Sentence, &a.Detail, &a.CreatedAt); err != nil {
			return nil, fmt.Errorf("store: recent action scan: %w", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: recent action rows: %w", err)
	}
	return out, nil
}

func (r *sqliteStageRepo) SetActionResult(ctx context.Context, id int64, result, code, sentence, detail string) error {
	res, err := r.db.ExecContext(ctx,
		`UPDATE action_request SET result = ?, code = ?, sentence = ?, detail = ? WHERE id = ?`,
		result, code, sentence, detail, id)
	if err != nil {
		return fmt.Errorf("store: action result: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: action result rows: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("store: action result %d: %w", id, ErrNotFound)
	}
	return nil
}

// InboxEntry is one open work item with its newest stage run, in inbox order.
type InboxEntry struct {
	Item WorkItem
	// Run is nil while the item has no stage run yet.
	Run        *StageRun
	AgeSeconds int64
}

// inboxRank orders the inbox: blocked, waiting for a person, stalled, failed,
// running or pending, waiting on an external check, then everything else.
// stallOn is 1 while a stale heartbeat may mark a run stalled.
const inboxRank = `CASE
	WHEN r.state = 'blocked' THEN 0
	WHEN r.state = 'waiting_human' THEN 1
	WHEN r.state = 'running' AND ? = 1 AND r.last_heartbeat_at < ? THEN 2
	WHEN r.state = 'failed' THEN 3
	WHEN r.state IN ('running', 'pending') THEN 4
	WHEN r.state = 'waiting_external' THEN 5
	ELSE 6 END`

// inboxAge counts from started_at for a live run, from ended_at for a
// terminal one, and from the row's creation before a run ever started.
const inboxAge = `? - CASE
	WHEN r.state IN ('done', 'failed', 'skipped', 'cancelled') AND r.ended_at > 0 THEN r.ended_at
	WHEN r.started_at > 0 THEN r.started_at
	WHEN r.id IS NOT NULL THEN r.created_at
	ELSE w.created_at END`

// ListInbox returns one page of open work items with their newest stage run,
// ranked so the item that needs an operator comes first whatever its age.
func (r *sqliteStageRepo) ListInbox(ctx context.Context, repo string, now time.Time, stallAfter time.Duration, limit, offset int) ([]InboxEntry, error) {
	if limit <= 0 {
		return nil, nil
	}
	where := `w.state = ?`
	args := []any{now.Unix(), string(WorkItemOpen)}
	if repo != "" {
		where += ` AND w.repo = ?`
		args = append(args, repo)
	}
	stallOn, heartbeatBefore := 0, int64(0)
	if stallAfter > 0 {
		stallOn = 1
		heartbeatBefore = now.Add(-stallAfter).Unix()
	}
	args = append(args, stallOn, heartbeatBefore, now.Unix(), limit, offset)
	rows, err := r.db.QueryContext(ctx,
		`SELECT w.id, r.id, `+inboxAge+`
		 FROM work_item w
		 LEFT JOIN stage_run r ON r.id = (SELECT MAX(id) FROM stage_run WHERE work_item_id = w.id)
		 WHERE `+where+`
		 ORDER BY `+inboxRank+`, `+inboxAge+` DESC, w.id
		 LIMIT ? OFFSET ?`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: inbox page: %w", err)
	}
	var refs []inboxRef
	for rows.Next() {
		var rf inboxRef
		var runID sql.NullInt64
		if err := rows.Scan(&rf.itemID, &runID, &rf.age); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("store: inbox page scan: %w", err)
		}
		rf.runID = runID.Int64
		refs = append(refs, rf)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("store: inbox page rows: %w", err)
	}
	_ = rows.Close()

	itemIDs := make([]string, 0, len(refs))
	runIDs := make([]any, 0, len(refs))
	for _, rf := range refs {
		itemIDs = append(itemIDs, rf.itemID)
		if rf.runID != 0 {
			runIDs = append(runIDs, rf.runID)
		}
	}
	items, err := r.workItemsByIDs(ctx, itemIDs)
	if err != nil {
		return nil, err
	}
	runs := map[int64]StageRun{}
	if len(runIDs) > 0 {
		marks, runArgs := inList(runIDs)
		list, err := r.listRuns(ctx, `SELECT `+stageRunColumns+` FROM stage_run WHERE id IN (`+marks+`)`, runArgs...)
		if err != nil {
			return nil, err
		}
		for _, run := range list {
			runs[run.ID] = run
		}
	}
	out := make([]InboxEntry, 0, len(refs))
	for _, rf := range refs {
		item, ok := items[rf.itemID]
		if !ok {
			continue
		}
		e := InboxEntry{Item: item, AgeSeconds: rf.age}
		if run, ok := runs[rf.runID]; ok {
			e.Run = &run
		}
		out = append(out, e)
	}
	return out, nil
}

type inboxRef struct {
	itemID string
	runID  int64
	age    int64
}

func inList(values []any) (string, []any) {
	marks := ""
	for i := range values {
		if i > 0 {
			marks += ","
		}
		marks += "?"
	}
	return marks, values
}

func (r *sqliteStageRepo) workItemsByIDs(ctx context.Context, ids []string) (map[string]WorkItem, error) {
	out := map[string]WorkItem{}
	if len(ids) == 0 {
		return out, nil
	}
	values := make([]any, 0, len(ids))
	for _, id := range ids {
		values = append(values, id)
	}
	marks, args := inList(values)
	rows, err := r.db.QueryContext(ctx,
		`SELECT id, repo, number, kind, spec_ref, spec_sha, state, created_at, updated_at
		 FROM work_item WHERE id IN (`+marks+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: inbox items: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var w WorkItem
		var kind, state string
		if err := rows.Scan(&w.ID, &w.Repo, &w.Number, &kind, &w.SpecRef, &w.SpecSHA, &state, &w.CreatedAt, &w.UpdatedAt); err != nil {
			return nil, fmt.Errorf("store: inbox item scan: %w", err)
		}
		w.Kind, w.State = WorkItemKind(kind), WorkItemState(state)
		out[w.ID] = w
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: inbox item rows: %w", err)
	}
	return out, nil
}

// CountWaitingInputs returns waiting-input counts per work item in one query.
func (r *sqliteStageRepo) CountWaitingInputs(ctx context.Context, workItemIDs []string) (map[string]int, error) {
	if len(workItemIDs) == 0 {
		return map[string]int{}, nil
	}
	marks := ""
	args := make([]any, 0, len(workItemIDs)+1)
	for i, id := range workItemIDs {
		if i > 0 {
			marks += ","
		}
		marks += "?"
		args = append(args, id)
	}
	args = append(args, string(StageInputWaiting))
	rows, err := r.db.QueryContext(ctx,
		`SELECT sr.work_item_id, COUNT(*) FROM stage_input si
		 JOIN stage_run sr ON sr.id = si.stage_run_id
		 WHERE sr.work_item_id IN (`+marks+`) AND si.state = ?
		 GROUP BY sr.work_item_id`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: waiting input counts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int{}
	var itemID string
	var n int
	for rows.Next() {
		if err := rows.Scan(&itemID, &n); err != nil {
			return nil, fmt.Errorf("store: waiting input count scan: %w", err)
		}
		out[itemID] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: waiting input count rows: %w", err)
	}
	return out, nil
}
