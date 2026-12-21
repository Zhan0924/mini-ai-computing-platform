//go:build integration

package main

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/Zhan0924/mini-ai-computing-platform/internal/scheduler"
)

func TestPostgresQueuePrefixesMatchFullPlan(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	d.submit(s, "hold A", 4, nil)
	holdB := d.submit(s, "hold B", 2, nil)
	// A global LIMIT would hide the two-card job behind an arbitrarily long
	// prefix. Build a real queue through the Worker, not synthetic task rows.
	d.exec(`INSERT INTO operations(cluster_id, tenant_id, key, kind, payload)
		SELECT 'local', 'local', gen_random_uuid(), 'submit',
		       jsonb_build_object('name','queued-' || i, 'gpus', CASE WHEN i <= 128 THEN 4 ELSE 1 + i % 4 END)
		FROM generate_series(1,192) i ORDER BY i`)
	for {
		processed, err := s.runWorkerCycle(d.ctx, false, workerLockTimeout)
		dbOK(t, err)
		if !processed {
			break
		}
	}
	var all []scheduler.Job
	for _, task := range d.snapshot().Tasks {
		if task.Status == "QUEUED" {
			id, err := strconv.ParseInt(task.ID, 10, 64)
			dbOK(t, err)
			all = append(all, scheduler.Job{ID: id, GPUs: task.GPUs})
		}
	}
	if len(all) != 192 {
		t.Fatalf("expected the entire queue to be waiting, got %d", len(all))
	}
	tx := d.begin()
	for _, policy := range []string{scheduler.SkipFirst, scheduler.SkipBest, scheduler.StrictBest} {
		for a := 0; a <= 4; a++ {
			for b := 0; b <= 2; b++ {
				if a+b == 0 {
					continue
				}
				nodes := []scheduler.Node{{Name: "node-a", Free: []int{0, 1, 2, 3}[:a]}, {Name: "node-b", Free: []int{0, 1}[:b]}}
				jobs, err := s.queuedCandidates(d.ctx, tx, policy, a+b, max(a, b))
				dbOK(t, err)
				bound := a + b
				if policy != scheduler.StrictBest {
					for demand := 2; demand <= max(a, b); demand++ {
						bound += (a + b) / demand
					}
				}
				want, got := scheduler.Plan(nodes, all, policy), scheduler.Plan(nodes, jobs, policy)
				if len(jobs) > bound || !reflect.DeepEqual(want, got) {
					t.Fatalf("%s free=(%d,%d) candidates=%d bound=%d: got %v, full plan %v", policy, a, b, len(jobs), bound, got, want)
				}
			}
		}
	}
	dbOK(t, tx.Commit(d.ctx))
	d.action(s, "complete", holdB.ID, 200)
	snap := d.snapshot()
	for _, task := range snap.Tasks {
		if task.Name == "queued-129" {
			dbWantTask(t, task, "RUNNING", "node-b", "")
			dbWantSlots(t, snap, task.ID, 0, 1)
			return
		}
	}
	t.Fatal("the first feasible job behind the large prefix disappeared")
}
