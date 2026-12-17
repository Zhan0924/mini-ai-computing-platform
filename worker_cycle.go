package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Zhan0924/mini-ai-computing-platform/internal/scheduler"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type workerCommand struct {
	id, tenant, kind string
	name             string
	gpus             int
	duration         *int
	target           int64
	policy           string
}

type workerOutcome struct {
	statusCode    int
	code, message string
	taskID        int64
	changed       bool
}

func (s Store) runCycle(ctx context.Context) error {
	_, err := s.runWorkerCycle(ctx, false, workerLockTimeout)
	return err
}

func (s Store) runWorkerCycle(ctx context.Context, recovering bool, lockTimeout time.Duration) (_ bool, cycleErr error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true)`, strconv.FormatInt(lockTimeout.Milliseconds(), 10)); err != nil {
		return false, err
	}
	lockStarted := time.Now()
	var policy string
	var revision int64
	if err := tx.QueryRow(ctx, `SELECT policy, revision FROM cluster WHERE id=$1 FOR NO KEY UPDATE`, s.Cluster).Scan(&policy, &revision); err != nil {
		return false, fmt.Errorf("lock cluster %q: %w", s.Cluster, err)
	}
	lockWait := time.Since(lockStarted)
	if !scheduler.ValidPolicy(policy) {
		return false, fmt.Errorf("cluster %q uses unsupported policy %q", s.Cluster, policy)
	}
	if recovering {
		if err := s.checkWorkerAllocations(ctx, tx); err != nil {
			return false, err
		}
	}

	var cmd workerCommand
	var version int
	var payload []byte
	err = tx.QueryRow(ctx, `SELECT id::text, tenant_id, kind, payload_version, payload
		FROM operations WHERE cluster_id=$1 AND state='PENDING' ORDER BY seq LIMIT 1`, s.Cluster).
		Scan(&cmd.id, &cmd.tenant, &cmd.kind, &version, &payload)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	if cmd.id != "" {
		defer func() {
			if cycleErr != nil {
				cycleErr = fmt.Errorf("cluster %q operation %s (%s): %w", s.Cluster, cmd.id, cmd.kind, cycleErr)
			}
		}()
		if err := cmd.decode(version, payload); err != nil {
			return false, err
		}
	}

	// A separate statement after acquiring the lock is essential: using
	// transaction_timestamp() would include time spent waiting for that lock.
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return false, err
	}
	expired, err := s.expireWorkerTasks(ctx, tx, now)
	if err != nil {
		return false, err
	}

	var outcome workerOutcome
	if cmd.id != "" {
		outcome, err = s.applyWorkerCommand(ctx, tx, cmd, now, &policy)
		if err != nil {
			return false, err
		}
	}
	placed, err := s.placeWorkerTasks(ctx, tx, policy, now)
	if err != nil {
		return false, err
	}
	if expired != 0 || placed != 0 || outcome.changed {
		if err := tx.QueryRow(ctx, `UPDATE cluster SET revision=revision+1, policy=$2 WHERE id=$1 RETURNING revision`,
			s.Cluster, policy).Scan(&revision); err != nil {
			return false, err
		}
	}
	if cmd.id != "" {
		if err := s.finalizeWorkerCommand(ctx, tx, cmd, outcome, policy, revision, now); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	if cmd.id != "" || expired != 0 || placed != 0 || recovering {
		slog.Info("worker cycle committed", "cluster", s.Cluster, "operation", cmd.id, "action", cmd.kind,
			"task", outcome.taskID, "result", outcome.statusCode, "policy", policy, "revision", revision,
			"lockWait", lockWait, "cycleTime", time.Since(lockStarted), "expired", expired, "placed", placed)
	}
	return cmd.id != "", nil
}

func (c *workerCommand) decode(version int, payload []byte) error {
	if version != 1 {
		return fmt.Errorf("unsupported payload version %d", version)
	}
	if (c.tenant == "system") != (c.kind == "configure") {
		return errors.New("command is outside its permitted tenant scope")
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	switch c.kind {
	case "submit":
		var p struct {
			Name            string `json:"name"`
			GPUs            int    `json:"gpus"`
			DurationSeconds *int   `json:"durationSeconds"`
		}
		if err := dec.Decode(&p); err != nil {
			return errors.New("invalid submission payload")
		}
		if p.Name == "" || strings.TrimSpace(p.Name) != p.Name || utf8.RuneCountInString(p.Name) > 64 ||
			strings.ContainsFunc(p.Name, unicode.IsControl) || p.GPUs < 1 ||
			(p.DurationSeconds != nil && (*p.DurationSeconds < 1 || *p.DurationSeconds > 86400)) {
			return errors.New("invalid submission parameters")
		}
		c.name, c.gpus, c.duration = p.Name, p.GPUs, p.DurationSeconds
	case "complete", "cancel":
		var p struct {
			ID string `json:"id"`
		}
		if err := dec.Decode(&p); err != nil {
			return errors.New("invalid task command payload")
		}
		id, err := strconv.ParseInt(p.ID, 10, 64)
		if err != nil || id < 1 || strconv.FormatInt(id, 10) != p.ID {
			return errors.New("invalid task identifier")
		}
		c.target = id
	case "configure":
		var p struct {
			Policy string `json:"policy"`
		}
		if err := dec.Decode(&p); err != nil || !scheduler.ValidPolicy(p.Policy) {
			return errors.New("unsupported configuration payload")
		}
		c.policy = p.Policy
	default:
		return errors.New("unsupported command kind")
	}
	return nil
}

func (s Store) applyWorkerCommand(ctx context.Context, tx pgx.Tx, c workerCommand, now time.Time, policy *string) (workerOutcome, error) {
	switch c.kind {
	case "submit":
		var id int64
		err := tx.QueryRow(ctx, `INSERT INTO tasks (cluster_id, tenant_id, submit_operation_id, name, gpus, duration_seconds, status, created_at)
			SELECT $1, $2, $3, $4, $5, $6, 'QUEUED', $7
			WHERE EXISTS (SELECT 1 FROM gpu_slots WHERE cluster_id=$1 GROUP BY node HAVING count(*) >= $5::integer)
			RETURNING id`, s.Cluster, c.tenant, c.id, c.name, c.gpus, c.duration, now).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			err = errors.New("accepted submission exceeds physical node capacity")
		}
		return workerOutcome{statusCode: http.StatusCreated, taskID: id, changed: true}, err
	case "configure":
		changed := *policy != c.policy
		*policy = c.policy
		return workerOutcome{statusCode: http.StatusOK, changed: changed}, nil
	}

	var target workerTask
	target.id, target.tenant = c.target, c.tenant
	err := tx.QueryRow(ctx, `SELECT status, gpus, deadline_at FROM tasks WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3`,
		s.Cluster, target.tenant, target.id).Scan(&target.status, &target.gpus, &target.deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return workerOutcome{statusCode: http.StatusNotFound, code: "TASK_NOT_FOUND", message: "Task not found"}, nil
	}
	if err != nil {
		return workerOutcome{}, err
	}
	requested := "COMPLETED"
	if c.kind == "cancel" {
		requested = "CANCELED"
	}
	out := workerOutcome{statusCode: http.StatusOK, taskID: target.id}
	switch {
	case target.status == requested:
		return out, nil
	case target.status == "RUNNING" || (target.status == "QUEUED" && requested == "CANCELED"):
		out.changed = true
		return out, s.finishWorkerTask(ctx, tx, target, now, requested)
	default:
		out.statusCode, out.code = http.StatusConflict, "INVALID_TRANSITION"
		out.message = "Task cannot be " + strings.ToLower(requested) + " from " + target.status
		return out, nil
	}
}

func (s Store) finalizeWorkerCommand(ctx context.Context, tx pgx.Tx, c workerCommand, out workerOutcome, policy string, revision int64, now time.Time) error {
	var body struct {
		Task      *taskView `json:"task,omitempty"`
		Revision  string    `json:"revision,omitempty"`
		Policy    string    `json:"policy,omitempty"`
		Code      string    `json:"code,omitempty"`
		Message   string    `json:"message,omitempty"`
		RequestID string    `json:"requestId,omitempty"`
	}
	if out.code != "" {
		body.Code, body.Message, body.RequestID = out.code, out.message, c.id
	}
	if c.kind == "configure" {
		body.Policy = policy
		body.Revision = strconv.FormatInt(revision, 10)
	}
	if out.taskID != 0 {
		view, err := scanTask(tx.QueryRow(ctx, `SELECT `+taskColumns+` FROM tasks WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3`,
			s.Cluster, c.tenant, out.taskID))
		if err != nil {
			return err
		}
		if view.Status == "QUEUED" {
			var total, largest int
			if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(free),0), COALESCE(max(free),0) FROM (
				SELECT count(*) AS free FROM gpu_slots g LEFT JOIN allocations a USING (cluster_id,node,slot)
				WHERE g.cluster_id=$1 AND a.task_id IS NULL GROUP BY g.node
			) n`, s.Cluster).Scan(&total, &largest); err != nil {
				return err
			}
			reason := scheduler.WaitReason(total, largest, view.GPUs)
			view.WaitReason = &reason
		}
		body.Task = &view
		body.Revision = strconv.FormatInt(revision, 10)
	}
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return err
	}
	state := "APPLIED"
	if out.code != "" {
		state = "REJECTED"
	}
	tag, err := tx.Exec(ctx, `UPDATE operations SET state=$4, result=$5, resolved_at=$6
		WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3 AND state='PENDING'`,
		s.Cluster, c.tenant, c.id, state, Result{StatusCode: out.statusCode, Body: jsonBody}, now)
	return workerAffected(tag, err, 1, "resolve operation")
}

func workerAffected(tag pgconn.CommandTag, err error, want int, action string) error {
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	if n := tag.RowsAffected(); n != int64(want) {
		return fmt.Errorf("%s affected %d rows; expected %d", action, n, want)
	}
	return nil
}
