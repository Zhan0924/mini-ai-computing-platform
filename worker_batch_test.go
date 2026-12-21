//go:build integration

package main

import (
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func batchAccept(d *dbFixture, kind, payload string) Operation {
	d.t.Helper()
	return d.accept(d.store, uuid.NewString(), kind, payload)
}

func batchRevision(t *testing.T, snap snapshotView) int64 {
	t.Helper()
	n, err := strconv.ParseInt(snap.Revision, 10, 64)
	dbOK(t, err)
	return n
}

func batchResult(d *dbFixture, s Store, op Operation, status int, revision int64) dbResultBody {
	d.t.Helper()
	got := d.result(s, op.ID, status)
	if want := strconv.FormatInt(revision, 10); got.Revision != want {
		d.t.Fatalf("operation %s revision = %q, want %s", op.ID, got.Revision, want)
	}
	return got
}

func TestPostgresWorkerBatchLimitAndOrderedReceipts(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	a := d.submit(s, "node A holder", 4, nil)
	b := d.submit(s, "node B holder", 2, nil)
	first := d.submit(s, "first queued", 4, nil)
	base := batchRevision(t, d.snapshot())

	ops := []Operation{
		batchAccept(d, "submit", `{"name":"second queued","gpus":4}`),
		batchAccept(d, "complete", dbTarget(first.ID)),
		batchAccept(d, "complete", dbTarget(a.ID)),
		batchAccept(d, "cancel", dbTarget(first.ID)),
		batchAccept(d, "complete", dbTarget(first.ID)),
		batchAccept(d, "cancel", dbTarget(first.ID)),
		batchAccept(d, "complete", dbTarget(a.ID)),
		batchAccept(d, "cancel", dbTarget("999999999")),
		batchAccept(d, "submit", `{"name":"one GPU successor","gpus":1}`),
		batchAccept(d, "cancel", dbTarget(b.ID)),
	}

	processed, err := s.runWorkerCycle(d.ctx, false, workerLockTimeout)
	dbOK(t, err)
	if !processed {
		t.Fatal("nonempty batch reported no processing")
	}
	for _, op := range ops[8:] {
		d.pending(s, op.ID)
	}

	submitted := batchResult(d, s, ops[0], http.StatusCreated, base+1).Task
	dbWantTask(t, submitted, "QUEUED", "", "CAPACITY")
	tooEarly := batchResult(d, s, ops[1], http.StatusConflict, base+1)
	dbWantTask(t, tooEarly.Task, "QUEUED", "", "CAPACITY")
	released := batchResult(d, s, ops[2], http.StatusOK, base+2).Task
	dbWantTask(t, released, "COMPLETED", "node-a", "")
	canceled := batchResult(d, s, ops[3], http.StatusOK, base+3).Task
	dbWantTask(t, canceled, "CANCELED", "node-a", "")
	conflict := batchResult(d, s, ops[4], http.StatusConflict, base+3)
	repeatCancel := batchResult(d, s, ops[5], http.StatusOK, base+3).Task
	repeatComplete := batchResult(d, s, ops[6], http.StatusOK, base+3).Task
	if tooEarly.Code != "INVALID_TRANSITION" || conflict.Code != "INVALID_TRANSITION" ||
		!reflect.DeepEqual(conflict.Task, canceled) || !reflect.DeepEqual(repeatCancel, canceled) ||
		!reflect.DeepEqual(repeatComplete, released) {
		t.Fatal("rejection or repeated command changed its task outcome")
	}
	if missing := d.result(s, ops[7].ID, http.StatusNotFound); missing.Code != "TASK_NOT_FOUND" {
		t.Fatalf("missing-task receipt: %#v", missing)
	}
	firstBatch := d.snapshot()
	if batchRevision(t, firstBatch) != base+3 {
		t.Fatalf("first batch revision = %s, want %d", firstBatch.Revision, base+3)
	}
	second := dbTask(t, firstBatch, submitted.ID)
	dbWantTask(t, second, "RUNNING", "node-a", "")
	if released.FinishedAt == nil || canceled.StartedAt == nil || !canceled.StartedAt.Equal(*released.FinishedAt) ||
		canceled.FinishedAt == nil || second.StartedAt == nil || !second.StartedAt.Equal(*canceled.FinishedAt) {
		t.Fatal("dependent tasks did not fill the slots at each command's release time")
	}
	dbWantSlots(t, firstBatch, first.ID)
	dbWantSlots(t, firstBatch, second.ID, 0, 1, 2, 3)
	dbCheckSnapshot(t, firstBatch)

	dbOK(t, s.runCycle(d.ctx))
	successor := batchResult(d, s, ops[8], http.StatusCreated, base+4).Task
	dbWantTask(t, successor, "QUEUED", "", "CAPACITY")
	batchResult(d, s, ops[9], http.StatusOK, base+5)
	final := d.snapshot()
	dbWantTask(t, dbTask(t, final, successor.ID), "RUNNING", "node-b", "")
	dbWantSlots(t, final, successor.ID, 0)
	dbCheckSnapshot(t, final)
	processed, err = s.runWorkerCycle(d.ctx, false, workerLockTimeout)
	dbOK(t, err)
	if processed || batchRevision(t, d.snapshot()) != base+5 {
		t.Fatal("drained worker replayed work or advanced the revision")
	}
}

func TestPostgresWorkerBatchConfigureBoundary(t *testing.T) {
	for _, policy := range []string{"skip-best", "skip-first"} {
		t.Run(policy, func(t *testing.T) {
			d := newDBFixture(t)
			s, config := d.store, d.store
			config.Tenant = "system"
			d.apply(config, "configure", `{"policy":"strict-best"}`, http.StatusOK)
			b := d.submit(s, "node B holder", 2, nil)
			d.submit(s, "node A holder", 1, nil)
			head := d.submit(s, "fragmented head", 4, nil)
			// With five free GPUs after release, a global LIMIT 5 would
			// hide every fitting task from either skipping policy.
			for range 4 {
				d.submit(s, "another fragmented task", 4, nil)
			}
			first := d.submit(s, "first small", 1, nil)
			wide := d.submit(s, "first wide", 3, nil)
			second := d.submit(s, "second small", 1, nil)
			third := d.submit(s, "third small", 1, nil)
			laterWide := d.submit(s, "later wide", 3, nil)
			base := batchRevision(t, d.snapshot())

			release := batchAccept(d, "complete", dbTarget(b.ID))
			blocked := batchAccept(d, "complete", dbTarget(first.ID))
			change := d.accept(config, uuid.NewString(), "configure", fmt.Sprintf(`{"policy":%q}`, policy))
			finish := batchAccept(d, "complete", dbTarget(first.ID))

			dbOK(t, s.runCycle(d.ctx))
			batchResult(d, s, release, http.StatusOK, base+1)
			beforeChange := batchResult(d, s, blocked, http.StatusConflict, base+1)
			dbWantTask(t, beforeChange.Task, "QUEUED", "", "HEAD_BLOCKED")
			d.pending(config, change.ID)
			d.pending(s, finish.ID)
			strict := d.snapshot()
			if strict.Policy != "strict-best" {
				t.Fatalf("policy before configure's cycle = %s", strict.Policy)
			}
			dbWantTask(t, dbTask(t, strict, head.ID), "QUEUED", "", "FRAGMENTED")
			dbCheckSnapshot(t, strict)

			dbOK(t, s.runCycle(d.ctx))
			configReceipt := batchResult(d, config, change, http.StatusOK, base+2)
			d.pending(s, finish.ID)
			skipping := d.snapshot()
			if configReceipt.Policy != policy || skipping.Policy != policy || batchRevision(t, skipping) != base+2 {
				t.Fatalf("configure did not commit its own policy and revision: %#v", configReceipt)
			}
			firstNode := "node-b"
			if policy == "skip-first" {
				firstNode = "node-a"
				dbWantTask(t, dbTask(t, skipping, wide.ID), "QUEUED", "", "CAPACITY")
				dbWantSlots(t, skipping, third.ID, 3)
			} else {
				dbWantSlots(t, skipping, wide.ID, 1, 2, 3)
				dbWantTask(t, dbTask(t, skipping, third.ID), "QUEUED", "", "CAPACITY")
			}
			dbWantTask(t, dbTask(t, skipping, first.ID), "RUNNING", firstNode, "")
			dbWantTask(t, dbTask(t, skipping, second.ID), "RUNNING", firstNode, "")
			dbWantTask(t, dbTask(t, skipping, laterWide.ID), "QUEUED", "", "CAPACITY")
			dbCheckSnapshot(t, skipping)

			dbOK(t, s.runCycle(d.ctx))
			completed := batchResult(d, s, finish, http.StatusOK, base+3).Task
			dbWantTask(t, completed, "COMPLETED", firstNode, "")
			final := d.snapshot()
			dbWantTask(t, dbTask(t, final, third.ID), "RUNNING", firstNode, "")
			dbWantSlots(t, final, first.ID)
			dbCheckSnapshot(t, final)
		})
	}
}

func TestPostgresWorkerBatchCommitsOnlyValidPrefix(t *testing.T) {
	for _, kind := range []string{"future-command", "submit"} {
		t.Run(kind, func(t *testing.T) {
			d := newDBFixture(t)
			s := d.store
			first := batchAccept(d, "submit", `{"name":"first","gpus":1}`)
			second := batchAccept(d, "submit", `{"name":"second","gpus":1}`)
			var badID string
			dbOK(t, s.Pool.QueryRow(d.ctx, `INSERT INTO operations (cluster_id,tenant_id,key,kind,payload)
				VALUES ('local','local',$1,$2,'{}') RETURNING id::text`, uuid.NewString(), kind).Scan(&badID))
			last := batchAccept(d, "submit", `{"name":"last","gpus":1}`)

			dbOK(t, s.runCycle(d.ctx))
			batchResult(d, s, first, http.StatusCreated, 1)
			batchResult(d, s, second, http.StatusCreated, 2)
			d.pending(s, badID)
			d.pending(s, last.ID)
			processed, err := s.runWorkerCycle(d.ctx, false, workerLockTimeout)
			if err == nil || processed {
				t.Fatalf("invalid queue head: processed=%t, error=%v", processed, err)
			}
			d.pending(s, badID)
			d.pending(s, last.ID)
			if snap := d.snapshot(); snap.Revision != "2" || len(snap.Tasks) != 2 {
				t.Fatalf("invalid queue head did not preserve the valid prefix: revision=%s tasks=%d", snap.Revision, len(snap.Tasks))
			}
			d.exec(`UPDATE operations SET kind='submit', payload='{"name":"repaired","gpus":1}' WHERE id=$1`, badID)
			dbOK(t, s.runCycle(d.ctx))
			batchResult(d, s, Operation{ID: badID}, http.StatusCreated, 3)
			batchResult(d, s, last, http.StatusCreated, 4)
			dbCheckSnapshot(t, d.snapshot())
		})
	}
}

func TestPostgresWorkerBatchRollsBackSQLFailures(t *testing.T) {
	for _, at := range []string{"middle placement", "version publication", "tail commit"} {
		t.Run(at, func(t *testing.T) {
			d := newDBFixture(t)
			s := d.store
			a := d.submit(s, "node A holder", 4, nil)
			d.submit(s, "node B holder", 2, nil)
			first := d.submit(s, "first queued", 4, nil)
			second := d.submit(s, "second queued", 4, nil)
			release := batchAccept(d, "complete", dbTarget(a.ID))
			cancel := batchAccept(d, "cancel", dbTarget(first.ID))
			arrival := batchAccept(d, "submit", `{"name":"tail arrival","gpus":1}`)
			before := d.snapshot()
			base := batchRevision(t, before)

			d.exec(`CREATE FUNCTION reject_batch_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'injected batch failure'; END; $$`)
			table := "allocations"
			if at == "middle placement" {
				d.exec(fmt.Sprintf(`CREATE TRIGGER reject_batch_mutation BEFORE INSERT ON allocations
					FOR EACH ROW WHEN (NEW.task_id = %s) EXECUTE FUNCTION reject_batch_mutation()`, second.ID))
			} else if at == "version publication" {
				table = "cluster"
				d.exec(`CREATE TRIGGER reject_batch_mutation BEFORE UPDATE ON cluster
					FOR EACH ROW EXECUTE FUNCTION reject_batch_mutation()`)
			} else {
				table = "operations"
				d.exec(fmt.Sprintf(`CREATE CONSTRAINT TRIGGER reject_batch_mutation AFTER UPDATE ON operations
					DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
					WHEN (OLD.state = 'PENDING' AND NEW.id = '%s'::uuid) EXECUTE FUNCTION reject_batch_mutation()`, arrival.ID))
			}

			processed, err := d.newStore(1).runWorkerCycle(d.ctx, false, workerLockTimeout)
			dbSQLState(t, err, "P0001")
			if at != "middle placement" {
				for _, detail := range []string{s.Cluster, "batchId=" + release.ID, cancel.ID, arrival.ID} {
					if !strings.Contains(err.Error(), detail) {
						t.Fatalf("batch failure omits %s: %v", detail, err)
					}
				}
			}
			if processed {
				t.Fatal("failed batch reported committed work")
			}
			for _, op := range []Operation{release, cancel, arrival} {
				d.pending(s, op.ID)
			}
			after := d.snapshot()
			if after.Revision != before.Revision || !reflect.DeepEqual(after.Tasks, before.Tasks) ||
				!reflect.DeepEqual(after.Nodes, before.Nodes) {
				t.Fatal("failed batch leaked a revision, task mutation, or allocation")
			}

			d.exec(`DROP TRIGGER reject_batch_mutation ON ` + table)
			dbOK(t, s.runCycle(d.ctx))
			released := batchResult(d, s, release, http.StatusOK, base+1).Task
			canceled := batchResult(d, s, cancel, http.StatusOK, base+2).Task
			queued := batchResult(d, s, arrival, http.StatusCreated, base+3).Task
			dbWantTask(t, released, "COMPLETED", "node-a", "")
			dbWantTask(t, canceled, "CANCELED", "node-a", "")
			dbWantTask(t, queued, "QUEUED", "", "CAPACITY")
			final := d.snapshot()
			dbWantSlots(t, final, a.ID)
			dbWantSlots(t, final, first.ID)
			dbWantSlots(t, final, second.ID, 0, 1, 2, 3)
			dbCheckSnapshot(t, final)
		})
	}
}

func TestPostgresWorkerBatchUsesClockForEachCommand(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	a := d.submit(s, "node A holder", 4, nil)
	d.submit(s, "node B holder", 2, nil)
	duration := 1
	timed := d.submit(s, "timed successor", 4, &duration)
	next := d.submit(s, "successor after expiration", 1, nil)
	base := batchRevision(t, d.snapshot())
	release := batchAccept(d, "complete", dbTarget(a.ID))
	cancel := batchAccept(d, "cancel", dbTarget(timed.ID))

	// The first command starts the timed task. Wait inside PostgreSQL for its
	// actual deadline, before adjudicating the second command in the same batch.
	d.exec(fmt.Sprintf(`CREATE FUNCTION await_batch_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_sleep_until(NEW.deadline_at);
			RETURN NEW;
		END; $$;
		CREATE TRIGGER await_batch_deadline AFTER UPDATE ON tasks FOR EACH ROW
		WHEN (OLD.status = 'QUEUED' AND NEW.status = 'RUNNING' AND NEW.id = %s)
		EXECUTE FUNCTION await_batch_deadline()`, timed.ID))

	dbOK(t, s.runCycle(d.ctx))
	released := batchResult(d, s, release, http.StatusOK, base+1).Task
	conflict := batchResult(d, s, cancel, http.StatusConflict, base+2)
	if conflict.Code != "INVALID_TRANSITION" {
		t.Fatalf("cancel after expiration: %#v", conflict)
	}
	timed = conflict.Task
	dbWantTask(t, timed, "COMPLETED", "node-a", "")
	if timed.StartedAt == nil || released.FinishedAt == nil || !timed.StartedAt.Equal(*released.FinishedAt) ||
		timed.DeadlineAt == nil || timed.DeadlineAt.Sub(*timed.StartedAt) != time.Second ||
		timed.FinishedAt == nil || !timed.FinishedAt.Equal(*timed.DeadlineAt) {
		t.Fatalf("timed task did not start at release and finish at its deadline: %#v", timed)
	}
	var adjudicated time.Time
	dbOK(t, s.Pool.QueryRow(d.ctx, `SELECT resolved_at FROM operations WHERE id=$1`, cancel.ID).Scan(&adjudicated))
	snap := d.snapshot()
	next = dbTask(t, snap, next.ID)
	dbWantTask(t, next, "RUNNING", "node-a", "")
	if adjudicated.Before(*timed.DeadlineAt) || next.StartedAt == nil || !next.StartedAt.Equal(adjudicated) {
		t.Fatalf("expiration handoff started at %v, adjudicated at %s, deadline %s", next.StartedAt, adjudicated, timed.DeadlineAt)
	}
	dbWantSlots(t, snap, timed.ID)
	dbWantSlots(t, snap, next.ID, 0)
	dbCheckSnapshot(t, snap)
}
