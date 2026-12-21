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

// Do not wait to fill a batch: the first visible command can run immediately.
const workerBatchLimit = 8

type workerCommand struct {
	id, tenant, kind string
	created, picked  time.Time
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

func (s Store) runWorkerCycle(ctx context.Context, recovering bool, lockTimeout time.Duration) (bool, error) {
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

	commands, err := s.pendingCommands(ctx, tx)
	if err != nil {
		return false, err
	}
	// Even an empty scan must expire overdue tasks and recover queued work.
	var steps [workerBatchLimit]workerStep
	var writes pgx.Batch
	initialRevision := revision
	for i := range max(1, len(commands)) {
		var cmd workerCommand
		if len(commands) != 0 {
			cmd = commands[i]
		}
		step, err := s.decide(ctx, tx, cmd, &policy, revision, &writes)
		if err != nil {
			return false, s.commandError(cmd, err)
		}
		steps[i] = step
		revision = step.revision
	}
	if revision != initialRevision {
		writes.Queue(`UPDATE cluster SET revision=$2, policy=$3 WHERE id=$1`, s.Cluster, revision, policy)
	}
	if writes.Len() > 0 {
		if err := s.flushWorkerWrites(ctx, tx, &writes, commands); err != nil {
			return false, s.batchError("publish", commands, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, s.batchError("commit", commands, err)
	}
	elapsed := time.Since(lockStarted)
	if len(commands) == 0 {
		step := steps[0]
		if recovering || step.expired != 0 || step.placed != 0 {
			step.log(s.Cluster, policy, workerCommand{}, "", 0, 0, lockWait, elapsed)
		}
	} else {
		for i, cmd := range commands {
			steps[i].log(s.Cluster, policy, cmd, commands[0].id, i+1, len(commands), lockWait, elapsed)
		}
	}
	return len(commands) > 0, nil
}

// Select once under the cluster lock. A configuration change has its own
// commit boundary. A malformed command cannot strand a valid prefix or let
// later commands pass it: it becomes a hard error at the next batch head.
func (s Store) pendingCommands(ctx context.Context, tx pgx.Tx) ([]workerCommand, error) {
	// Read one clock value after the statement snapshot. statement_timestamp()
	// can predate a concurrent insert that became visible just before the snapshot.
	rows, err := tx.Query(ctx, `WITH pickup AS MATERIALIZED (SELECT clock_timestamp() AS picked_at)
		SELECT id::text, tenant_id, kind, payload_version, payload,
		created_at, (SELECT picked_at FROM pickup) FROM operations
		WHERE cluster_id=$1 AND state='PENDING' ORDER BY seq LIMIT $2`, s.Cluster, workerBatchLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var commands []workerCommand
	for rows.Next() {
		var cmd workerCommand
		var version int
		var payload []byte
		if err := rows.Scan(&cmd.id, &cmd.tenant, &cmd.kind, &version, &payload, &cmd.created, &cmd.picked); err != nil {
			return nil, err
		}
		if cmd.kind == "configure" && len(commands) > 0 {
			break
		}
		if err := cmd.decode(version, payload); err != nil {
			if len(commands) == 0 {
				return nil, s.commandError(cmd, err)
			}
			break
		}
		if commands == nil {
			commands = make([]workerCommand, 0, workerBatchLimit)
		}
		commands = append(commands, cmd)
		if cmd.kind == "configure" {
			break
		}
	}
	return commands, rows.Err()
}

func (s Store) commandError(cmd workerCommand, err error) error {
	if cmd.id == "" {
		return err
	}
	return fmt.Errorf("cluster %q operation %s (%s): %w", s.Cluster, cmd.id, cmd.kind, err)
}

// A deferred constraint or a lost commit response cannot be attributed to
// one command. Preserve all operation IDs for reconciliation, never payloads.
func (s Store) batchError(stage string, commands []workerCommand, err error) error {
	if len(commands) == 0 {
		return fmt.Errorf("cluster %q %s scan: %w", s.Cluster, stage, err)
	}
	ids := make([]string, len(commands))
	for i := range commands {
		ids[i] = commands[i].id
	}
	return fmt.Errorf("cluster %q %s batchId=%s operations=%v: %w", s.Cluster, stage, ids[0], ids, err)
}

type workerStep struct {
	workerPlacement
	at       time.Time
	revision int64
	expired  int
	outcome  workerOutcome
}

func (s Store) decide(ctx context.Context, tx pgx.Tx, cmd workerCommand, policy *string, revision int64, writes *pgx.Batch) (workerStep, error) {
	step := workerStep{revision: revision}
	// Use a fresh database time per command, never the transaction start time.
	// The deadline index lets the usual manual-only path skip the expiration scan.
	var earliest *time.Time
	err := tx.QueryRow(ctx, `SELECT clock_timestamp(), min(deadline_at) FROM tasks
		WHERE cluster_id=$1 AND status='RUNNING' AND deadline_at IS NOT NULL`, s.Cluster).Scan(&step.at, &earliest)
	if err != nil {
		return step, err
	}
	if earliest != nil && !step.at.Before(*earliest) {
		step.expired, err = s.expireWorkerTasks(ctx, tx, step.at)
		if err != nil {
			return step, err
		}
	}
	if cmd.id != "" {
		step.outcome, err = s.applyWorkerCommand(ctx, tx, cmd, step.at, policy)
		if err != nil {
			return step, err
		}
	}
	step.workerPlacement, err = s.placeWorkerTasks(ctx, tx, *policy, step.at)
	if err != nil {
		return step, err
	}
	if step.expired != 0 || step.placed != 0 || step.outcome.changed {
		step.revision++
	}
	if cmd.id != "" {
		// Capture the receipt now, before a later command can modify this task.
		err = s.finalizeWorkerCommand(ctx, tx, cmd, step, *policy, writes)
	}
	return step, err
}

// Only receipts and the final cluster version can be deferred: the next
// decision needs all preceding task and allocation mutations inside the tx.
func (s Store) flushWorkerWrites(ctx context.Context, tx pgx.Tx, writes *pgx.Batch, commands []workerCommand) error {
	results := tx.SendBatch(ctx, writes)
	defer results.Close()
	for _, cmd := range commands {
		tag, err := results.Exec()
		if err := workerAffected(tag, err, 1, "resolve operation"); err != nil {
			return s.commandError(cmd, err)
		}
	}
	if writes.Len() > len(commands) {
		tag, err := results.Exec()
		if err := workerAffected(tag, err, 1, "publish cluster version"); err != nil {
			return err
		}
	}
	return results.Close()
}

func (step workerStep) log(cluster, policy string, cmd workerCommand, batchID string, index, size int, lockWait, elapsed time.Duration) {
	var queueWait, commandWait time.Duration
	if cmd.id != "" {
		queueWait = cmd.picked.Sub(cmd.created)
		commandWait = step.at.Sub(cmd.created)
	}
	slog.Info("worker cycle committed", "cluster", cluster, "operation", cmd.id, "action", cmd.kind,
		"task", step.outcome.taskID, "result", step.outcome.statusCode, "policy", policy, "revision", step.revision,
		"lockWait", lockWait, "cycleTime", elapsed, "expired", step.expired, "placed", step.placed,
		"batchId", batchID, "batchIndex", index, "batchSize", size, "queueWait", queueWait,
		"commandWait", commandWait, "candidates", step.candidates)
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

func (s Store) finalizeWorkerCommand(ctx context.Context, tx pgx.Tx, c workerCommand, step workerStep, policy string, writes *pgx.Batch) error {
	out := step.outcome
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
		body.Revision = strconv.FormatInt(step.revision, 10)
	}
	if out.taskID != 0 {
		view, err := scanTask(tx.QueryRow(ctx, `SELECT `+taskColumns+` FROM tasks WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3`,
			s.Cluster, c.tenant, out.taskID))
		if err != nil {
			return err
		}
		if view.Status == "QUEUED" {
			reason := scheduler.WaitReason(step.free, step.largest, view.GPUs)
			view.WaitReason = &reason
		}
		body.Task = &view
		body.Revision = strconv.FormatInt(step.revision, 10)
	}
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return err
	}
	state := "APPLIED"
	if out.code != "" {
		state = "REJECTED"
	}
	writes.Queue(`UPDATE operations SET state=$4, result=$5, resolved_at=$6
		WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3 AND state='PENDING'`,
		s.Cluster, c.tenant, c.id, state, Result{StatusCode: out.statusCode, Body: jsonBody}, step.at)
	return nil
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
