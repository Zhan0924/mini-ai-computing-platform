package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Zhan0924/mini-ai-computing-platform/internal/scheduler"
	"github.com/jackc/pgx/v5"
)

type workerTask struct {
	id             int64
	tenant, status string
	gpus           int
	deadline       *time.Time
}

func (s Store) checkWorkerAllocations(ctx context.Context, tx pgx.Tx) error {
	// The foreign keys and slot primary key already enforce uniqueness,
	// topology, and RUNNING ownership; check the remaining exact-count invariant.
	var id int64
	var allocated, requested int
	err := tx.QueryRow(ctx, `SELECT t.id, count(a.slot), t.gpus FROM tasks t
		LEFT JOIN allocations a ON a.cluster_id=t.cluster_id AND a.task_id=t.id
		WHERE t.cluster_id=$1 AND t.status='RUNNING'
		GROUP BY t.id, t.gpus HAVING count(a.slot) <> t.gpus ORDER BY t.id LIMIT 1`,
		s.Cluster).Scan(&id, &allocated, &requested)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("cluster %q task %d has %d assigned slots; requested %d", s.Cluster, id, allocated, requested)
}

func workerTermination(now time.Time, deadline *time.Time, requested string) (status string, finishedAt time.Time) {
	if deadline != nil && !now.Before(*deadline) {
		return "COMPLETED", *deadline
	}
	return requested, now
}

func (s Store) expireWorkerTasks(ctx context.Context, tx pgx.Tx, now time.Time) (int, error) {
	rows, err := tx.Query(ctx, `SELECT id, tenant_id, gpus, deadline_at FROM tasks
		WHERE cluster_id=$1 AND status='RUNNING' AND deadline_at <= $2 ORDER BY id`, s.Cluster, now)
	if err != nil {
		return 0, err
	}
	tasks, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (workerTask, error) {
		t := workerTask{status: "RUNNING"}
		err := row.Scan(&t.id, &t.tenant, &t.gpus, &t.deadline)
		return t, err
	})
	if err != nil {
		return 0, err
	}
	for _, task := range tasks {
		if err := s.finishWorkerTask(ctx, tx, task, now, "COMPLETED"); err != nil {
			return 0, fmt.Errorf("expire task %d: %w", task.id, err)
		}
	}
	return len(tasks), nil
}

func (s Store) finishWorkerTask(ctx context.Context, tx pgx.Tx, t workerTask, now time.Time, requested string) error {
	status, finishedAt := workerTermination(now, t.deadline, requested)
	if t.status == "RUNNING" {
		tag, err := tx.Exec(ctx, `DELETE FROM allocations WHERE cluster_id=$1 AND task_id=$2`, s.Cluster, t.id)
		if err := workerAffected(tag, err, t.gpus, "release slots"); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE tasks SET status=$4, finished_at=$5
		WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3 AND status=$6`,
		s.Cluster, t.tenant, t.id, status, finishedAt, t.status)
	return workerAffected(tag, err, 1, "finish task")
}

func (s Store) placeWorkerTasks(ctx context.Context, tx pgx.Tx, policy string, now time.Time) (int, error) {
	nodes, err := s.freeWorkerNodes(ctx, tx)
	if err != nil || len(nodes) == 0 {
		return 0, err
	}
	rows, err := tx.Query(ctx, `SELECT id, gpus FROM tasks WHERE cluster_id=$1 AND status='QUEUED' ORDER BY id`, s.Cluster)
	if err != nil {
		return 0, err
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[scheduler.Job])
	if err != nil || len(jobs) == 0 {
		return 0, err
	}
	plan := scheduler.Plan(nodes, jobs, policy)
	if err := scheduler.ValidatePlan(nodes, jobs, plan); err != nil {
		return 0, fmt.Errorf("invalid placement plan: %w", err)
	}
	for _, placement := range plan {
		tag, err := tx.Exec(ctx, `UPDATE tasks SET status='RUNNING', node=$3, started_at=$4,
			deadline_at=$4::timestamptz + duration_seconds * interval '1 second'
			WHERE cluster_id=$1 AND id=$2 AND status='QUEUED'`,
			s.Cluster, placement.ID, placement.Node, now)
		if err := workerAffected(tag, err, 1, "start queued task"); err != nil {
			return 0, fmt.Errorf("task %d: %w", placement.ID, err)
		}
		tag, err = tx.Exec(ctx, `INSERT INTO allocations (cluster_id,node,slot,task_id)
			SELECT $1, $2, slot, $3 FROM unnest($4::integer[]) AS slots(slot)`,
			s.Cluster, placement.Node, placement.ID, placement.Slots)
		if err := workerAffected(tag, err, len(placement.Slots), "assign slots"); err != nil {
			return 0, fmt.Errorf("task %d: %w", placement.ID, err)
		}
	}
	return len(plan), nil
}

func (s Store) freeWorkerNodes(ctx context.Context, tx pgx.Tx) ([]scheduler.Node, error) {
	rows, err := tx.Query(ctx, `SELECT g.node, g.slot FROM gpu_slots g LEFT JOIN allocations a USING (cluster_id,node,slot)
		WHERE g.cluster_id=$1 AND a.task_id IS NULL ORDER BY g.node, g.slot`, s.Cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var nodes []scheduler.Node
	for rows.Next() {
		var name string
		var slot int
		if err := rows.Scan(&name, &slot); err != nil {
			return nil, err
		}
		if len(nodes) == 0 || nodes[len(nodes)-1].Name != name {
			nodes = append(nodes, scheduler.Node{Name: name})
		}
		node := &nodes[len(nodes)-1]
		node.Free = append(node.Free, slot)
	}
	return nodes, rows.Err()
}
