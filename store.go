package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/Zhan0924/mini-ai-computing-platform/internal/scheduler"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(6937039373693765271::bigint)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY)`); err != nil {
		return err
	}
	for _, entry := range entries {
		var applied bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM schema_migrations WHERE version = $1)`, entry.Name()).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		sql, err := migrations.ReadFile("migrations/" + entry.Name())
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("apply migration %s: %w", entry.Name(), err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, entry.Name()); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

type Store struct {
	Pool            *pgxpool.Pool
	Cluster, Tenant string
}

var (
	errKey           = errors.New("idempotency key already used with different parameters")
	errGeneration    = errors.New("cluster generation changed")
	errMissing       = errors.New("operation not found")
	errInvalidResult = errors.New("invalid operation result")
)

type Operation struct {
	ID     string  `json:"id"`
	State  string  `json:"state"`
	Result *Result `json:"result"`
}

type Result struct {
	StatusCode int             `json:"statusCode"`
	Body       json.RawMessage `json:"body"`
}

func (s Store) accept(ctx context.Context, key, generation, kind string, payload []byte) (Operation, error) {
	if generation == "" && kind != "configure" {
		return Operation{}, errGeneration
	}
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Operation{}, err
	}
	defer tx.Rollback(ctx)
	if generation != "" {
		var current bool
		if err := tx.QueryRow(ctx, `SELECT generation = $2::uuid FROM cluster WHERE id = $1`, s.Cluster, generation).Scan(&current); err != nil {
			return Operation{}, err
		}
		if !current {
			return Operation{}, errGeneration
		}
	}

	var op Operation
	err = tx.QueryRow(ctx, `
		INSERT INTO operations (cluster_id, tenant_id, key, kind, payload)
		VALUES ($1, $2, $3, $4, $5::jsonb)
		ON CONFLICT (cluster_id, tenant_id, key) DO NOTHING
		RETURNING id::text, state`, s.Cluster, s.Tenant, key, kind, payload).Scan(&op.ID, &op.State)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// The conflicting insert can commit after the INSERT statement's snapshot.
		// Read it using a new statement and compare the persisted normalized request.
		var same bool
		var result []byte
		if err := tx.QueryRow(ctx, `
			SELECT id::text, state, result, kind = $4 AND payload_version = 1 AND payload = $5::jsonb
			FROM operations WHERE cluster_id = $1 AND tenant_id = $2 AND key = $3`,
			s.Cluster, s.Tenant, key, kind, payload).Scan(&op.ID, &op.State, &result, &same); err != nil {
			return Operation{}, err
		}
		if !same {
			return Operation{}, errKey
		}
		if err := decodeResult(&op, result); err != nil {
			return Operation{}, err
		}
	case err != nil:
		return Operation{}, err
	default:
		if _, err := tx.Exec(ctx, `SELECT pg_notify('platform_operations', $1)`, s.Cluster); err != nil {
			return Operation{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Operation{}, err
	}
	return op, nil
}

func (s Store) operation(ctx context.Context, id string) (Operation, error) {
	var op Operation
	var result []byte
	err := s.Pool.QueryRow(ctx, `
		SELECT id::text, state, result FROM operations
		WHERE cluster_id = $1 AND tenant_id = $2 AND id = $3`, s.Cluster, s.Tenant, id).Scan(&op.ID, &op.State, &result)
	if errors.Is(err, pgx.ErrNoRows) {
		return Operation{}, errMissing
	}
	if err != nil {
		return Operation{}, err
	}
	if err := decodeResult(&op, result); err != nil {
		return Operation{}, err
	}
	return op, nil
}

func decodeResult(op *Operation, raw []byte) error {
	if op.State == "PENDING" && raw == nil {
		return nil
	}
	var result Result
	if err := json.Unmarshal(raw, &result); err != nil {
		return fmt.Errorf("%w for operation %s: %v", errInvalidResult, op.ID, err)
	}
	body := bytes.TrimSpace(result.Body)
	validStatus := op.State == "APPLIED" && (result.StatusCode == 200 || result.StatusCode == 201) ||
		op.State == "REJECTED" && (result.StatusCode == 404 || result.StatusCode == 409)
	if !validStatus || len(body) == 0 || body[0] != '{' {
		return fmt.Errorf("%w for operation %s: incompatible state, status, or body", errInvalidResult, op.ID)
	}
	op.Result = &result
	return nil
}

func (s Store) capacity(ctx context.Context) (int, error) {
	return s.capacityForGeneration(ctx, "")
}

func (s Store) capacityForGeneration(ctx context.Context, generation string) (int, error) {
	var capacity *int
	err := s.Pool.QueryRow(ctx, `
		SELECT CASE WHEN generation = coalesce(nullif($2, '')::uuid, generation) THEN
			coalesce((SELECT max(slots) FROM (
				SELECT count(*) AS slots FROM gpu_slots WHERE cluster_id = $1 GROUP BY node
			) AS counts), 0)
		END
		FROM cluster WHERE id = $1`, s.Cluster, generation).Scan(&capacity)
	if err != nil {
		return 0, err
	}
	if capacity == nil {
		return 0, errGeneration
	}
	return *capacity, nil
}

type taskView struct {
	ID              string     `json:"id"`
	Name            string     `json:"name"`
	GPUs            int        `json:"gpus"`
	DurationSeconds *int       `json:"durationSeconds"`
	Status          string     `json:"status"`
	Node            *string    `json:"node"`
	CreatedAt       time.Time  `json:"createdAt"`
	StartedAt       *time.Time `json:"startedAt"`
	DeadlineAt      *time.Time `json:"deadlineAt"`
	FinishedAt      *time.Time `json:"finishedAt"`
	WaitReason      *string    `json:"waitReason"`
}

const taskColumns = `id, name, gpus, duration_seconds, status, node, created_at, started_at, deadline_at, finished_at`

func scanTask(row pgx.Row) (taskView, error) {
	var task taskView
	var id int64
	if err := row.Scan(&id, &task.Name, &task.GPUs, &task.DurationSeconds, &task.Status, &task.Node,
		&task.CreatedAt, &task.StartedAt, &task.DeadlineAt, &task.FinishedAt); err != nil {
		return taskView{}, err
	}
	task.ID = strconv.FormatInt(id, 10)
	task.CreatedAt = task.CreatedAt.UTC()
	toUTC(task.StartedAt)
	toUTC(task.DeadlineAt)
	toUTC(task.FinishedAt)
	return task, nil
}

func toUTC(t *time.Time) {
	if t != nil {
		*t = t.UTC()
	}
}

type slotView struct {
	Index    int     `json:"index"`
	TaskID   *string `json:"taskId"`
	Occupied bool    `json:"occupied,omitempty"` // Set only when an owner is outside the viewing tenant.
}

type nodeView struct {
	Name  string     `json:"name"`
	Slots []slotView `json:"slots"`
}

type snapshotView struct {
	Generation      string     `json:"generation"`
	Revision        string     `json:"revision"`
	ServerTime      time.Time  `json:"serverTime"`
	Policy          string     `json:"policy"`
	Nodes           []nodeView `json:"nodes"`
	Tasks           []taskView `json:"tasks"`
	OldestPendingAt *time.Time `json:"oldestPendingAt"`
}

func (s Store) snapshot(ctx context.Context) (any, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	view := snapshotView{Nodes: []nodeView{}, Tasks: []taskView{}}
	if err := tx.QueryRow(ctx, `
		SELECT generation::text, revision::text, clock_timestamp(), policy FROM cluster WHERE id = $1`,
		s.Cluster).Scan(&view.Generation, &view.Revision, &view.ServerTime, &view.Policy); err != nil {
		return nil, err
	}
	view.ServerTime = view.ServerTime.UTC()
	rows, err := tx.Query(ctx, `
		SELECT n.name, g.slot, own.id::text, a.task_id IS NOT NULL FROM nodes AS n
		LEFT JOIN gpu_slots AS g ON (g.cluster_id, g.node) = (n.cluster_id, n.name)
		LEFT JOIN allocations AS a ON (a.cluster_id, a.node, a.slot) = (g.cluster_id, g.node, g.slot)
		LEFT JOIN tasks AS own ON (own.cluster_id, own.id, own.tenant_id) = (a.cluster_id, a.task_id, $2)
		WHERE n.cluster_id = $1 ORDER BY n.name, g.slot`, s.Cluster, s.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var totalFree, largestFree, nodeFree int
	for rows.Next() {
		var name string
		var index pgtype.Int4
		var taskID *string
		var occupied bool
		if err := rows.Scan(&name, &index, &taskID, &occupied); err != nil {
			return nil, err
		}
		if len(view.Nodes) == 0 || view.Nodes[len(view.Nodes)-1].Name != name {
			view.Nodes = append(view.Nodes, nodeView{Name: name, Slots: []slotView{}})
			nodeFree = 0
		}
		if index.Valid {
			node := &view.Nodes[len(view.Nodes)-1]
			node.Slots = append(node.Slots, slotView{Index: int(index.Int32), TaskID: taskID, Occupied: occupied && taskID == nil})
			if !occupied {
				totalFree++
				nodeFree++
				largestFree = max(largestFree, nodeFree)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `SELECT `+taskColumns+` FROM tasks WHERE cluster_id = $1 AND tenant_id = $2 ORDER BY id DESC`, s.Cluster, s.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		if task.Status == "QUEUED" {
			reason := scheduler.WaitReason(totalFree, largestFree, task.GPUs)
			task.WaitReason = &reason
		}
		view.Tasks = append(view.Tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.QueryRow(ctx, `
		SELECT min(created_at) FROM operations WHERE cluster_id = $1 AND tenant_id = $2 AND state = 'PENDING'`,
		s.Cluster, s.Tenant).Scan(&view.OldestPendingAt); err != nil {
		return nil, err
	}
	toUTC(view.OldestPendingAt)
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return view, nil
}
