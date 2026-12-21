//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type dbFixture struct {
	t          *testing.T
	ctx        context.Context
	config     *pgxpool.Config
	store      Store
	generation string
}

func newDBFixture(t *testing.T) *dbFixture {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Fatal("TEST_DATABASE_URL must point to a dedicated platform_test database")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil || config.ConnConfig.Database != "platform_test" {
		t.Fatal("TEST_DATABASE_URL must name the dedicated platform_test database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	admin, err := pgxpool.NewWithConfig(ctx, config.Copy())
	dbOK(t, err)
	t.Cleanup(admin.Close)
	var database string
	dbOK(t, admin.QueryRow(ctx, `SELECT current_database()`).Scan(&database))
	if database != "platform_test" {
		t.Fatal("connected database is not platform_test; refusing to write")
	}
	schema := pgx.Identifier{"test_" + strings.ReplaceAll(uuid.NewString(), "-", "")}.Sanitize()
	_, err = admin.Exec(ctx, `CREATE SCHEMA `+schema)
	dbOK(t, err)
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanupCtx, `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Errorf("drop isolated test schema: %v", err)
		}
	})
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MinConns, config.MinIdleConns = 0, 0
	d := &dbFixture{t: t, ctx: ctx, config: config}
	d.store = d.newStore(8)
	dbOK(t, migrate(ctx, d.store.Pool))
	d.generation = d.snapshot().Generation
	return d
}

func dbOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func dbSQLState(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("wanted SQLSTATE %s, got %v", code, err)
	}
}

func (d *dbFixture) newStore(maxConns int32) Store {
	d.t.Helper()
	config := d.config.Copy()
	config.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(d.ctx, config)
	dbOK(d.t, err)
	d.t.Cleanup(pool.Close)
	return Store{Pool: pool, Cluster: "local", Tenant: "local"}
}

func (d *dbFixture) exec(sql string, args ...any) {
	d.t.Helper()
	_, err := d.store.Pool.Exec(d.ctx, sql, args...)
	dbOK(d.t, err)
}

func (d *dbFixture) begin() pgx.Tx {
	d.t.Helper()
	tx, err := d.store.Pool.Begin(d.ctx)
	dbOK(d.t, err)
	d.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = tx.Rollback(ctx)
	})
	return tx
}

func (d *dbFixture) snapshot() snapshotView {
	d.t.Helper()
	view, err := d.store.snapshot(d.ctx, snapshotQuery{})
	dbOK(d.t, err)
	return view.(snapshotView)
}

func (d *dbFixture) accept(s Store, key, kind, payload string) Operation {
	d.t.Helper()
	generation := d.generation
	if s.Cluster != d.store.Cluster {
		dbOK(d.t, s.Pool.QueryRow(d.ctx, `SELECT generation::text FROM cluster WHERE id=$1`, s.Cluster).Scan(&generation))
	}
	if kind == "configure" {
		generation = ""
	}
	op, err := s.accept(d.ctx, key, generation, kind, []byte(payload))
	dbOK(d.t, err)
	return op
}

func (d *dbFixture) apply(s Store, kind, payload string, wantStatus int) dbResultBody {
	d.t.Helper()
	op := d.accept(s, uuid.NewString(), kind, payload)
	dbOK(d.t, s.runCycle(d.ctx))
	return d.result(s, op.ID, wantStatus)
}

func (d *dbFixture) submit(s Store, name string, gpus int, duration *int) taskView {
	d.t.Helper()
	payload := fmt.Sprintf(`{"name":%q,"gpus":%d,"durationSeconds":null}`, name, gpus)
	if duration != nil {
		payload = fmt.Sprintf(`{"name":%q,"gpus":%d,"durationSeconds":%d}`, name, gpus, *duration)
	}
	return d.apply(s, "submit", payload, http.StatusCreated).Task
}

func (d *dbFixture) action(s Store, kind, id string, wantStatus int) dbResultBody {
	d.t.Helper()
	return d.apply(s, kind, dbTarget(id), wantStatus)
}

func dbTarget(id string) string { return fmt.Sprintf(`{"id":%q}`, id) }

type dbResultBody struct {
	Task     taskView `json:"task"`
	Revision string   `json:"revision"`
	Policy   string   `json:"policy"`
	Code     string   `json:"code"`
}

func (d *dbFixture) operation(s Store, id string) Operation {
	d.t.Helper()
	op, err := s.operation(d.ctx, id)
	dbOK(d.t, err)
	return op
}

func (d *dbFixture) result(s Store, id string, wantStatus int) dbResultBody {
	d.t.Helper()
	op := d.operation(s, id)
	wantState := "APPLIED"
	if wantStatus >= 400 {
		wantState = "REJECTED"
	}
	if op.State != wantState || op.Result == nil || op.Result.StatusCode != wantStatus {
		d.t.Fatalf("operation %s: got %#v, want %s with status %d", id, op, wantState, wantStatus)
	}
	var body dbResultBody
	dbOK(d.t, json.Unmarshal(op.Result.Body, &body))
	return body
}

func (d *dbFixture) pending(s Store, id string) {
	d.t.Helper()
	if op := d.operation(s, id); op.State != "PENDING" || op.Result != nil {
		d.t.Fatalf("operation %s is not pending: %#v", id, op)
	}
}

func dbTask(t *testing.T, snap snapshotView, id string) taskView {
	t.Helper()
	for _, task := range snap.Tasks {
		if task.ID == id {
			return task
		}
	}
	t.Fatalf("task %s missing from revision %s", id, snap.Revision)
	return taskView{}
}

func dbSlots(snap snapshotView, id string) []int {
	var slots []int
	for _, node := range snap.Nodes {
		for _, slot := range node.Slots {
			if slot.TaskID != nil && *slot.TaskID == id {
				slots = append(slots, slot.Index)
			}
		}
	}
	return slots
}

func dbWantSlots(t *testing.T, snap snapshotView, id string, want ...int) {
	t.Helper()
	if got := dbSlots(snap, id); !slices.Equal(got, want) {
		t.Fatalf("task %s slots = %v, want %v", id, got, want)
	}
}

// Examine an independently read, coherent, unredacted snapshot, not the planner.
func dbCheckSnapshot(t *testing.T, snap snapshotView) {
	t.Helper()
	tasks := make(map[string]taskView, len(snap.Tasks))
	for _, task := range snap.Tasks {
		tasks[task.ID] = task
	}
	counts := make(map[string]int)
	maxFree := 0
	for _, node := range snap.Nodes {
		seen := make(map[int]bool)
		free := 0
		for _, slot := range node.Slots {
			if seen[slot.Index] || slot.Occupied {
				t.Fatalf("duplicate or hidden slot in unredacted snapshot: %s slot %d", node.Name, slot.Index)
			}
			seen[slot.Index] = true
			if slot.TaskID == nil {
				free++
				continue
			}
			task := tasks[*slot.TaskID]
			if task.Status != "RUNNING" || task.Node == nil || *task.Node != node.Name {
				t.Fatalf("bad owner %s for %s slot %d", *slot.TaskID, node.Name, slot.Index)
			}
			counts[task.ID]++
		}
		maxFree = max(maxFree, free)
	}
	var queuedHead *taskView
	for i := range snap.Tasks {
		task := &snap.Tasks[i]
		want := 0
		if task.Status == "RUNNING" {
			want = task.GPUs
		}
		if counts[task.ID] != want {
			t.Fatalf("task %s (%s) owns %d slots, want %d", task.ID, task.Status, counts[task.ID], want)
		}
		if task.Status == "QUEUED" {
			queuedHead = task // snapshots are in descending ID order
			if snap.Policy != "strict-best" && task.GPUs <= maxFree {
				t.Fatalf("queued task %s fits on an idle node", task.ID)
			}
		}
	}
	if snap.Policy == "strict-best" && queuedHead != nil && queuedHead.GPUs <= maxFree {
		t.Fatalf("head task %s fits on an idle node", queuedHead.ID)
	}
}

func dbWantTask(t *testing.T, task taskView, status, node, reason string) {
	t.Helper()
	if task.Status != status || (node == "" && task.Node != nil) ||
		(node != "" && (task.Node == nil || *task.Node != node)) ||
		(reason == "" && task.WaitReason != nil) || (reason != "" && (task.WaitReason == nil || *task.WaitReason != reason)) {
		t.Fatalf("task %s: got %#v, want status=%s node=%s reason=%s", task.ID, task, status, node, reason)
	}
}

func TestPostgresDemoAndRepeatedActions(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	a := d.submit(s, "A", 4, nil)
	b := d.submit(s, "B", 2, nil)
	c := d.submit(s, "C", 1, nil)
	dbWantTask(t, a, "RUNNING", "node-a", "")
	dbWantTask(t, b, "RUNNING", "node-b", "")
	dbWantTask(t, c, "QUEUED", "", "CAPACITY")
	if c.StartedAt != nil || c.DeadlineAt != nil {
		t.Fatalf("queued task is already timed: %#v", c)
	}
	snap := d.snapshot()
	dbWantSlots(t, snap, a.ID, 0, 1, 2, 3)
	dbWantSlots(t, snap, b.ID, 0, 1)
	dbWantSlots(t, snap, c.ID)
	dbCheckSnapshot(t, snap)

	completed := d.action(s, "complete", a.ID, http.StatusOK)
	snap = d.snapshot()
	if completed.Revision != snap.Revision {
		t.Fatal("release and placement do not share the receipt revision")
	}
	dbWantTask(t, completed.Task, "COMPLETED", "node-a", "")
	dbWantSlots(t, snap, a.ID)
	dbWantTask(t, dbTask(t, snap, c.ID), "RUNNING", "node-a", "")
	dbWantSlots(t, snap, c.ID, 0)
	dbCheckSnapshot(t, snap)
	repeated := d.action(s, "complete", a.ID, http.StatusOK)
	conflict := d.action(s, "cancel", a.ID, http.StatusConflict)
	if repeated.Task.FinishedAt == nil || completed.Task.FinishedAt == nil ||
		!repeated.Task.FinishedAt.Equal(*completed.Task.FinishedAt) || repeated.Revision != completed.Revision ||
		conflict.Code != "INVALID_TRANSITION" || conflict.Revision != completed.Revision {
		t.Fatal("repeated or conflicting action altered completion")
	}
	canceled := d.action(s, "cancel", c.ID, http.StatusOK)
	repeated = d.action(s, "cancel", c.ID, http.StatusOK)
	conflict = d.action(s, "complete", c.ID, http.StatusConflict)
	if repeated.Task.FinishedAt == nil || canceled.Task.FinishedAt == nil ||
		!repeated.Task.FinishedAt.Equal(*canceled.Task.FinishedAt) || repeated.Revision != canceled.Revision ||
		conflict.Code != "INVALID_TRANSITION" || conflict.Revision != canceled.Revision {
		t.Fatal("repeated or conflicting action altered cancellation")
	}
	if got := d.action(s, "cancel", "9223372036854775807", http.StatusNotFound); got.Code != "TASK_NOT_FOUND" {
		t.Fatalf("missing task error = %q", got.Code)
	}
	snap = d.snapshot()
	dbWantSlots(t, snap, b.ID, 0, 1)
	dbWantSlots(t, snap, c.ID)
	dbCheckSnapshot(t, snap)
}

func TestPostgresA1ConcurrentSubmissionsAndWorkers(t *testing.T) {
	d := newDBFixture(t)
	a := d.submit(d.store, "A", 4, nil)
	b := d.submit(d.store, "B", 1, nil)
	apis := []Store{d.store, d.newStore(8)}
	const submissions = 32
	type accepted struct {
		op  Operation
		err error
	}
	start := make(chan struct{})
	acceptedOps := make(chan accepted, submissions)
	for i := range submissions {
		go func() {
			<-start
			payload := []byte(fmt.Sprintf(`{"name":"job-%d","gpus":1}`, i))
			op, err := apis[i%len(apis)].accept(d.ctx, uuid.NewString(), d.generation, "submit", payload)
			acceptedOps <- accepted{op, err}
		}()
	}
	acceptedAll := make(chan struct{})
	workerDone := make(chan error, 2)
	for range 2 {
		worker := d.newStore(1)
		go func() {
			<-start
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			admissionDone := false
			for {
				processed, err := worker.runWorkerCycle(d.ctx, false, workerLockTimeout)
				if err != nil || (!processed && admissionDone) {
					workerDone <- err
					return
				}
				if !processed {
					select {
					case <-acceptedAll:
						admissionDone = true
					case <-tick.C:
					case <-d.ctx.Done():
						workerDone <- d.ctx.Err()
						return
					}
				}
			}
		}()
	}
	close(start)
	ops := make(map[string]bool, submissions)
	for range submissions {
		out := <-acceptedOps
		dbOK(t, out.err)
		if ops[out.op.ID] {
			t.Fatalf("duplicate operation %s for distinct keys", out.op.ID)
		}
		ops[out.op.ID] = true
	}
	close(acceptedAll)
	dbCheckSnapshot(t, d.snapshot())
	for done := 0; done < 2; {
		select {
		case err := <-workerDone:
			dbOK(t, err)
			done++
		case <-d.ctx.Done():
			t.Fatal(d.ctx.Err())
		default:
			dbCheckSnapshot(t, d.snapshot())
		}
	}
	snap := d.snapshot()
	dbCheckSnapshot(t, snap)
	dbWantSlots(t, snap, a.ID, 0, 1, 2, 3)
	dbWantSlots(t, snap, b.ID, 0)
	var running, queued int
	ids := make(map[string]bool, submissions)
	for id := range ops {
		task := d.result(d.store, id, http.StatusCreated).Task
		if ids[task.ID] {
			t.Fatalf("two receipts reference task %s", task.ID)
		}
		ids[task.ID] = true
		switch task.Status {
		case "RUNNING":
			running++
			dbWantSlots(t, snap, task.ID, 1)
		case "QUEUED":
			queued++
		}
		if dbTask(t, snap, task.ID).Status != task.Status {
			t.Fatalf("task %s does not match its receipt", task.ID)
		}
	}
	if running != 1 || queued != submissions-1 || len(snap.Tasks) != submissions+2 {
		t.Fatalf("running/queued/total = %d/%d/%d", running, queued, len(snap.Tasks))
	}
}

func TestPostgresA2ConcurrentIdempotency(t *testing.T) {
	d := newDBFixture(t)
	apis := []Store{d.store, d.newStore(8)}
	const requests = 20
	const payload = `{"name":"same","gpus":2}`
	key := uuid.NewString()
	start := make(chan struct{})
	type accepted struct {
		op  Operation
		err error
	}
	responses := make(chan accepted, requests)
	for i := range requests {
		go func() {
			<-start
			op, err := apis[i%len(apis)].accept(d.ctx, key, d.generation, "submit", []byte(payload))
			responses <- accepted{op, err}
		}()
	}
	close(start)
	var id string
	for range requests {
		out := <-responses
		dbOK(t, out.err)
		if id != "" && out.op.ID != id {
			t.Fatalf("same key produced %s and %s", id, out.op.ID)
		}
		id = out.op.ID
	}
	dbOK(t, d.store.runCycle(d.ctx))
	original := d.operation(d.store, id)
	retry := d.accept(apis[1], key, "submit", `{"gpus":2,"name":"same"}`)
	if retry.ID != id || retry.State != "APPLIED" || retry.Result == nil ||
		original.Result == nil || !bytes.Equal(retry.Result.Body, original.Result.Body) {
		t.Fatalf("replay after lost response differs: original=%#v retry=%#v", original, retry)
	}
	for _, change := range [][2]string{{"submit", `{"name":"same","gpus":1}`}, {"cancel", `{"id":"1"}`}} {
		if _, err := apis[1].accept(d.ctx, key, d.generation, change[0], []byte(change[1])); !errors.Is(err, errKey) {
			t.Fatalf("different payload with same key: got %v", err)
		}
	}
	var ops, tasks int
	dbOK(t, d.store.Pool.QueryRow(d.ctx, `SELECT (SELECT count(*) FROM operations), (SELECT count(*) FROM tasks)`).Scan(&ops, &tasks))
	if ops != 1 || tasks != 1 {
		t.Fatalf("same key produced %d operations and %d tasks", ops, tasks)
	}
	dbCheckSnapshot(t, d.snapshot())
}

func TestPostgresA3ConcurrentTerminalActions(t *testing.T) {
	d := newDBFixture(t)
	a := d.submit(d.store, "A", 4, nil)
	d.submit(d.store, "B", 2, nil)
	c := d.submit(d.store, "C", 1, nil)
	const actions = 12
	type accepted struct {
		id, kind string
		err      error
	}
	start := make(chan struct{})
	api := []Store{d.store, d.newStore(8)}
	out := make(chan accepted, actions)
	for i := range actions {
		go func() {
			<-start
			kind := "cancel"
			if i%2 == 0 {
				kind = "complete"
			}
			op, err := api[i%len(api)].accept(d.ctx, uuid.NewString(), d.generation, kind, []byte(dbTarget(a.ID)))
			out <- accepted{op.ID, kind, err}
		}()
	}
	close(start)
	var ops []accepted
	for range actions {
		op := <-out
		dbOK(t, op.err)
		ops = append(ops, op)
	}
	for range actions {
		dbOK(t, d.store.runCycle(d.ctx))
	}
	snap := d.snapshot()
	final := dbTask(t, snap, a.ID)
	if final.FinishedAt == nil || (final.Status != "COMPLETED" && final.Status != "CANCELED") {
		t.Fatalf("no terminal winner: %#v", final)
	}
	for _, op := range ops {
		status := http.StatusConflict
		if (op.kind == "complete") == (final.Status == "COMPLETED") {
			status = http.StatusOK
		}
		got := d.result(d.store, op.id, status)
		if got.Task.Status != final.Status || got.Task.FinishedAt == nil || !got.Task.FinishedAt.Equal(*final.FinishedAt) ||
			got.Revision != snap.Revision {
			t.Fatalf("terminal state or revision changed during the race: %#v", got)
		}
	}
	c = dbTask(t, snap, c.ID)
	if c.StartedAt == nil || !c.StartedAt.Equal(*final.FinishedAt) {
		t.Fatal("successor did not start in the winning terminal transaction")
	}
	dbWantSlots(t, snap, c.ID, 0)
	dbCheckSnapshot(t, snap)
}

func TestPostgresA4RollbackAtMutationBoundaries(t *testing.T) {
	for _, fault := range []struct {
		name, event, table, condition string
	}{
		{"after release", "UPDATE", "tasks", "OLD.status='RUNNING' AND NEW.status='COMPLETED'"},
		{"during new assignment", "INSERT", "allocations", "NEW.slot=1"},
		{"before receipt", "UPDATE", "operations", "OLD.state='PENDING'"},
	} {
		t.Run(fault.name, func(t *testing.T) {
			d := newDBFixture(t)
			s := d.store
			a := d.submit(s, "A", 4, nil)
			d.submit(s, "B", 2, nil)
			c := d.submit(s, "C", 2, nil)
			baseline := d.snapshot().Revision
			op := d.accept(s, uuid.NewString(), "complete", dbTarget(a.ID))
			d.exec(`CREATE FUNCTION reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'injected integration failure'; END; $$`)
			d.exec(fmt.Sprintf(`CREATE TRIGGER reject_mutation BEFORE %s ON %s FOR EACH ROW WHEN (%s)
				EXECUTE FUNCTION reject_mutation()`, fault.event, fault.table, fault.condition))

			dbSQLState(t, d.newStore(1).runCycle(d.ctx), "P0001")
			d.pending(s, op.ID)
			snap := d.snapshot()
			if snap.Revision != baseline {
				t.Fatal("failed cycle incremented revision")
			}
			dbWantTask(t, dbTask(t, snap, a.ID), "RUNNING", "node-a", "")
			dbWantTask(t, dbTask(t, snap, c.ID), "QUEUED", "", "CAPACITY")
			dbWantSlots(t, snap, a.ID, 0, 1, 2, 3)
			dbWantSlots(t, snap, c.ID)
			dbCheckSnapshot(t, snap)

			d.exec(`DROP TRIGGER reject_mutation ON ` + fault.table)
			dbOK(t, s.runCycle(d.ctx))
			got := d.result(s, op.ID, http.StatusOK)
			dbWantTask(t, got.Task, "COMPLETED", "node-a", "")
			snap = d.snapshot()
			dbWantSlots(t, snap, a.ID)
			dbWantSlots(t, snap, c.ID, 0, 1)
			dbOK(t, s.runCycle(d.ctx))
			if d.snapshot().Revision != got.Revision {
				t.Fatal("replayed an already resolved command")
			}
			dbCheckSnapshot(t, snap)
		})
	}
}

func (d *dbFixture) backendPID(worker Store) int32 {
	d.t.Helper()
	var pid int32
	dbOK(d.t, worker.Pool.QueryRow(d.ctx, `SELECT pg_backend_pid()`).Scan(&pid))
	return pid
}

func (d *dbFixture) waitBlocked(pid, blocker int32) time.Time {
	d.t.Helper()
	var started time.Time
	d.eventually(func() bool {
		err := d.store.Pool.QueryRow(d.ctx, `SELECT xact_start FROM pg_stat_activity
			WHERE pid=$1 AND $2=ANY(pg_blocking_pids($1))`, pid, blocker).Scan(&started)
		if errors.Is(err, pgx.ErrNoRows) {
			return false
		}
		dbOK(d.t, err)
		return true
	})
	return started
}

func (d *dbFixture) eventually(condition func() bool) {
	d.t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-d.ctx.Done():
			d.t.Fatal(d.ctx.Err())
		case <-tick.C:
		}
	}
}

func TestPostgresA5WorkerDisconnectAndLostWakeup(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	a := d.submit(s, "A", 4, nil)
	d.submit(s, "B", 2, nil)
	c := d.submit(s, "C", 1, nil)
	before := d.snapshot()
	op := d.accept(s, uuid.NewString(), "complete", dbTarget(a.ID))
	control := d.begin()
	_, err := control.Exec(d.ctx, `SELECT pg_advisory_xact_lock(hashtext(current_schema()::text), 31659)`)
	dbOK(t, err)
	d.exec(`CREATE FUNCTION block_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(hashtext(current_schema()::text), 31659);
			RETURN NEW;
		END; $$;
		CREATE TRIGGER block_receipt BEFORE UPDATE ON operations FOR EACH ROW
		EXECUTE FUNCTION block_receipt()`)

	worker := d.newStore(1)
	workerPID := d.backendPID(worker)
	done := make(chan error, 1)
	go func() {
		_, err := worker.runWorkerCycle(d.ctx, false, 0)
		done <- err
	}()
	d.waitBlocked(workerPID, int32(control.Conn().PgConn().PID()))
	d.pending(s, op.ID)
	during := d.snapshot()
	if during.Revision != before.Revision {
		t.Fatal("fresh revision escaped the uncommitted cycle")
	}
	dbWantSlots(t, during, a.ID, 0, 1, 2, 3)
	dbWantSlots(t, during, c.ID)
	dbCheckSnapshot(t, during)

	var terminated bool
	dbOK(t, d.store.Pool.QueryRow(d.ctx, `SELECT pg_terminate_backend($1)`, workerPID).Scan(&terminated))
	if !terminated {
		t.Fatal("could not disconnect the blocked worker")
	}
	if err := <-done; err == nil {
		t.Fatal("disconnected worker reported a committed cycle")
	}
	dbOK(t, control.Commit(d.ctx))
	d.exec(`DROP TRIGGER block_receipt ON operations`)
	d.pending(s, op.ID)

	replacement := d.newStore(1)
	processed, err := replacement.runWorkerCycle(d.ctx, true, workerLockTimeout)
	dbOK(t, err)
	if !processed {
		t.Fatal("replacement did not pick up the pending command")
	}
	applied := d.result(s, op.ID, http.StatusOK)
	dbWantSlots(t, d.snapshot(), c.ID, 0)
	dbOK(t, replacement.runCycle(d.ctx))
	if d.snapshot().Revision != applied.Revision {
		t.Fatal("replacement replayed a committed command")
	}

	// Wait for initial recovery, then omit NOTIFY entirely. The normal
	// periodic scan must discover a command that never generated a wakeup.
	ctx, stop := context.WithCancel(d.ctx)
	workerDone := make(chan error, 1)
	var ready atomic.Bool
	go func() { workerDone <- replacement.work(ctx, &ready) }()
	t.Cleanup(func() {
		stop()
		if err := <-workerDone; err != nil {
			t.Errorf("replacement worker: %v", err)
		}
	})
	d.eventually(ready.Load)
	var silentID string
	dbOK(t, s.Pool.QueryRow(d.ctx, `INSERT INTO operations (cluster_id,tenant_id,key,kind,payload)
		VALUES ('local','local',$1,'submit','{"name":"silent","gpus":1}') RETURNING id::text`, uuid.NewString()).Scan(&silentID))
	d.eventually(func() bool { return d.operation(s, silentID).State != "PENDING" })
	d.result(s, silentID, http.StatusCreated)
	dbCheckSnapshot(t, d.snapshot())
}

func (d *dbFixture) databaseTime() time.Time {
	d.t.Helper()
	var now time.Time
	dbOK(d.t, d.store.Pool.QueryRow(d.ctx, `SELECT clock_timestamp()`).Scan(&now))
	return now
}

func (d *dbFixture) setDeadline(tx pgx.Tx, id string, deadline time.Time) {
	d.t.Helper()
	taskID, err := strconv.ParseInt(id, 10, 64)
	dbOK(d.t, err)
	tag, err := tx.Exec(d.ctx, `UPDATE tasks SET
		created_at=$2::timestamptz-duration_seconds*interval '1 second',
		started_at=$2::timestamptz-duration_seconds*interval '1 second', deadline_at=$2
		WHERE cluster_id='local' AND id=$1 AND status='RUNNING' AND duration_seconds IS NOT NULL`, taskID, deadline)
	dbOK(d.t, err)
	if tag.RowsAffected() != 1 {
		d.t.Fatalf("could not rebase the deadline of task %s", id)
	}
}

func TestPostgresA6CancellationUsesLockTime(t *testing.T) {
	for _, scenario := range []string{"before deadline", "after deadline", "cross deadline under lock"} {
		t.Run(scenario, func(t *testing.T) {
			d := newDBFixture(t)
			s := d.store
			duration := 3600
			a := d.submit(s, "A", 4, &duration)
			d.submit(s, "B", 2, nil)
			c := d.submit(s, "C", 1, nil)
			op := d.accept(s, uuid.NewString(), "cancel", dbTarget(a.ID))
			worker := d.newStore(1)
			ctrl := d.begin()
			var deadline time.Time
			if scenario == "cross deadline under lock" {
				_, err := ctrl.Exec(d.ctx, `SELECT id FROM cluster WHERE id='local' FOR NO KEY UPDATE`)
				dbOK(t, err)
				pid := d.backendPID(worker)
				done := make(chan error, 1)
				go func() {
					_, err := worker.runWorkerCycle(d.ctx, false, 0)
					done <- err
				}()
				workerStart := d.waitBlocked(pid, int32(ctrl.Conn().PgConn().PID()))
				deadline = d.databaseTime().UTC().Truncate(time.Microsecond)
				if !deadline.After(workerStart) {
					deadline = workerStart.Add(time.Microsecond)
				}
				d.setDeadline(ctrl, a.ID, deadline)
				d.eventually(func() bool { return d.databaseTime().After(deadline) })
				dbOK(t, ctrl.Commit(d.ctx))
				dbOK(t, <-done)
			} else {
				offset := -time.Minute
				if scenario == "before deadline" {
					offset = time.Minute
				}
				deadline = d.databaseTime().Add(offset)
				d.setDeadline(ctrl, a.ID, deadline)
				dbOK(t, ctrl.Commit(d.ctx))
				dbOK(t, worker.runCycle(d.ctx))
			}

			status, terminal := http.StatusConflict, "COMPLETED"
			if scenario == "before deadline" {
				status, terminal = http.StatusOK, "CANCELED"
			}
			result := d.result(s, op.ID, status)
			dbWantTask(t, result.Task, terminal, "node-a", "")
			finished := result.Task.FinishedAt
			if finished == nil || (status == http.StatusConflict && !finished.Equal(deadline)) ||
				(status == http.StatusOK && !finished.Before(deadline)) {
				t.Fatalf("finish time = %v, deadline = %s", finished, deadline)
			}
			snap := d.snapshot()
			if snap.Revision != result.Revision {
				t.Fatal("transition and its receipt used different revisions")
			}
			dbWantSlots(t, snap, c.ID, 0)
			dbCheckSnapshot(t, snap)
			if status == http.StatusConflict {
				repeated := d.action(s, "complete", a.ID, http.StatusOK)
				if repeated.Task.FinishedAt == nil || !repeated.Task.FinishedAt.Equal(deadline) ||
					repeated.Revision != snap.Revision {
					t.Fatal("manual completion rewrote automatic completion")
				}
			}
		})
	}
}

func TestPostgresA7RecoversElapsedTasksWithoutBackdatingStarts(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	duration := 3600
	expired := d.submit(s, "expired during downtime", 4, &duration)
	manual := d.submit(s, "manual", 1, nil)
	live := d.submit(s, "still live", 1, &duration)
	next := d.submit(s, "queued timed task", 3, &duration)

	tx := d.begin()
	deadline := d.databaseTime().Add(-time.Minute)
	d.setDeadline(tx, expired.ID, deadline)
	dbOK(t, tx.Commit(d.ctx))
	before := d.snapshot()
	dbWantTask(t, dbTask(t, before, expired.ID), "RUNNING", "node-a", "")
	dbWantTask(t, dbTask(t, before, next.ID), "QUEUED", "", "CAPACITY")

	lower := d.databaseTime()
	processed, err := d.newStore(1).runWorkerCycle(d.ctx, true, workerLockTimeout)
	dbOK(t, err)
	if processed {
		t.Fatal("the recovery should have run without a command")
	}
	upper := d.databaseTime()
	after := d.snapshot()
	expired = dbTask(t, after, expired.ID)
	next = dbTask(t, after, next.ID)
	dbWantTask(t, expired, "COMPLETED", "node-a", "")
	dbWantTask(t, next, "RUNNING", "node-a", "")
	if expired.FinishedAt == nil || !expired.FinishedAt.Equal(deadline) ||
		next.StartedAt == nil || next.StartedAt.Before(lower) || next.StartedAt.After(upper) ||
		next.DeadlineAt == nil || next.DeadlineAt.Sub(*next.StartedAt) != time.Hour {
		t.Fatalf("recovery times: expired=%v started=%v new deadline=%v", expired.FinishedAt, next.StartedAt, next.DeadlineAt)
	}
	for _, stable := range []taskView{live, manual} {
		got := dbTask(t, after, stable.ID)
		dbWantTask(t, got, "RUNNING", "node-b", "")
		if !slices.Equal(dbSlots(before, stable.ID), dbSlots(after, stable.ID)) ||
			got.StartedAt == nil || !got.StartedAt.Equal(*stable.StartedAt) {
			t.Fatalf("recovery moved or restarted task %s", stable.ID)
		}
	}
	dbCheckSnapshot(t, after)
	dbOK(t, s.runCycle(d.ctx))
	if d.snapshot().Revision != after.Revision {
		t.Fatal("unchanged recovery incremented revision")
	}
}

func TestPostgresA8QueueConstraintsAndPlacement(t *testing.T) {
	t.Run("strict head cancellation and batch placement", func(t *testing.T) {
		d := newDBFixture(t)
		s, config := d.store, d.store
		config.Tenant = "system"
		d.apply(config, "configure", `{"policy":"strict-best"}`, http.StatusOK)
		d.submit(s, "three running", 3, nil)
		head := d.submit(s, "head", 4, nil)
		removed := d.submit(s, "remove queued", 2, nil)
		first := d.submit(s, "first", 1, nil)
		second := d.submit(s, "second", 1, nil)
		dbWantTask(t, head, "QUEUED", "", "CAPACITY")
		dbWantTask(t, first, "QUEUED", "", "HEAD_BLOCKED")
		dbWantTask(t, second, "QUEUED", "", "HEAD_BLOCKED")
		conflict := d.action(s, "complete", first.ID, http.StatusConflict)
		dbWantTask(t, conflict.Task, "QUEUED", "", "HEAD_BLOCKED")
		canceled := d.action(s, "cancel", removed.ID, http.StatusOK)
		dbWantTask(t, canceled.Task, "CANCELED", "", "")
		if canceled.Task.StartedAt != nil || canceled.Task.FinishedAt == nil {
			t.Fatal("queued cancellation recorded a start or no finish")
		}
		got := d.action(s, "cancel", head.ID, http.StatusOK)
		snap := d.snapshot()
		first, second = dbTask(t, snap, first.ID), dbTask(t, snap, second.ID)
		dbWantTask(t, first, "RUNNING", "node-a", "")
		dbWantTask(t, second, "RUNNING", "node-b", "")
		if got.Revision != snap.Revision || first.StartedAt == nil || second.StartedAt == nil ||
			got.Task.FinishedAt == nil || !first.StartedAt.Equal(*got.Task.FinishedAt) ||
			!second.StartedAt.Equal(*got.Task.FinishedAt) {
			t.Fatal("queued tasks were not started together when strict head left")
		}
		dbCheckSnapshot(t, snap)
	})

	t.Run("fragmented and non-contiguous slots", func(t *testing.T) {
		d := newDBFixture(t)
		s, config := d.store, d.store
		config.Tenant = "system"
		d.apply(config, "configure", `{"policy":"skip-first"}`, http.StatusOK)
		a := d.submit(s, "slot zero", 1, nil)
		b := d.submit(s, "slot one", 1, nil)
		c := d.submit(s, "slot two", 1, nil)
		e := d.submit(s, "slot three", 1, nil)
		target := d.submit(s, "three non-contiguous", 3, nil)
		dbWantTask(t, target, "QUEUED", "", "CAPACITY")
		d.action(s, "complete", a.ID, http.StatusOK)
		dbWantTask(t, dbTask(t, d.snapshot(), target.ID), "QUEUED", "", "FRAGMENTED")
		d.action(s, "complete", c.ID, http.StatusOK)
		d.action(s, "complete", e.ID, http.StatusOK)
		snap := d.snapshot()
		dbWantSlots(t, snap, b.ID, 1)
		dbWantSlots(t, snap, target.ID, 0, 2, 3)
		dbCheckSnapshot(t, snap)
	})
}

func dbHTTP(s Store, method, path, payload, key, generation string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("X-Cluster-Generation", generation)
	res := httptest.NewRecorder()
	s.handler().ServeHTTP(res, req)
	return res
}

func TestPostgresA9OfflineWorkerLockTimeoutAndHTTPRecovery(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	key := uuid.NewString()
	const payload = `{"name":"worker stopped","gpus":1}`
	res := dbHTTP(s, http.MethodPost, "/api/v1/tasks", payload, key, d.generation)
	if res.Code != http.StatusAccepted {
		t.Fatalf("submit with no worker = %d: %s", res.Code, res.Body)
	}
	var accepted Operation
	dbOK(t, json.Unmarshal(res.Body.Bytes(), &accepted))
	path := "/api/v1/operations/" + accepted.ID
	if res.Header().Get("Location") != path || accepted.State != "PENDING" || accepted.Result != nil {
		t.Fatalf("missing pending receipt and location: %s", res.Body)
	}
	pending := d.snapshot()
	if pending.Revision != "0" || pending.OldestPendingAt == nil || len(pending.Tasks) != 0 {
		t.Fatal("acceptance did not preserve an independent pending command")
	}

	held := d.begin()
	_, err := held.Exec(d.ctx, `SELECT id FROM cluster WHERE id='local' FOR NO KEY UPDATE`)
	dbOK(t, err)
	worker := d.newStore(1)
	_, err = worker.runWorkerCycle(d.ctx, false, 35*time.Millisecond)
	dbSQLState(t, err, "55P03")
	d.pending(s, accepted.ID)
	dbOK(t, held.Commit(d.ctx))
	dbOK(t, worker.runCycle(d.ctx))

	res = dbHTTP(s, http.MethodGet, path, "", "", "")
	if res.Code != http.StatusOK {
		t.Fatalf("recover receipt = %d: %s", res.Code, res.Body)
	}
	var resolved Operation
	dbOK(t, json.Unmarshal(res.Body.Bytes(), &resolved))
	if resolved.ID != accepted.ID || resolved.State != "APPLIED" || resolved.Result == nil ||
		resolved.Result.StatusCode != http.StatusCreated {
		t.Fatalf("unexpected recovered receipt: %s", res.Body)
	}
	res = dbHTTP(s, http.MethodPost, "/api/v1/tasks", payload, key, d.generation)
	if res.Code != http.StatusCreated {
		t.Fatalf("same key did not recover the original result: %d %s", res.Code, res.Body)
	}
	var replayedBody, originalBody bytes.Buffer
	dbOK(t, json.Compact(&replayedBody, res.Body.Bytes()))
	dbOK(t, json.Compact(&originalBody, resolved.Result.Body))
	if !bytes.Equal(replayedBody.Bytes(), originalBody.Bytes()) {
		t.Fatal("replay changed the original result body")
	}
	if snap := d.snapshot(); snap.OldestPendingAt != nil || len(snap.Tasks) != 1 {
		t.Fatal("retry left an extra pending operation or task")
	}

	unavailable := d.newStore(1)
	unavailable.Pool.Close()
	res = dbHTTP(unavailable, http.MethodPost, "/api/v1/tasks", payload, key, d.generation)
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("unavailable persistence returned %d: %s", res.Code, res.Body)
	}
	res = dbHTTP(s, http.MethodPost, "/api/v1/tasks", payload, key, uuid.NewString())
	if res.Code != http.StatusConflict {
		t.Fatalf("stale generation replay returned %d: %s", res.Code, res.Body)
	}
}

func TestPostgresA10ConfigureWithCompetingWorkers(t *testing.T) {
	d := newDBFixture(t)
	s, config := d.store, d.store
	config.Tenant = "system"
	t.Setenv("SCHEDULER_POLICY", "unregistered")
	t.Setenv("RELEASE_ID", uuid.NewString())
	if err := config.configure(d.ctx); err == nil || !strings.Contains(err.Error(), "unknown policy") {
		t.Fatalf("unknown policy was not rejected before accepting: %v", err)
	}
	var commands int
	dbOK(t, s.Pool.QueryRow(d.ctx, `SELECT count(*) FROM operations`).Scan(&commands))
	if commands != 0 {
		t.Fatalf("unknown policy inserted %d operations", commands)
	}

	d.apply(config, "configure", `{"policy":"strict-best"}`, http.StatusOK)
	a := d.submit(s, "three", 3, nil)
	head := d.submit(s, "head", 4, nil)
	small := d.submit(s, "small", 2, nil)
	dbWantTask(t, small, "QUEUED", "", "HEAD_BLOCKED")
	before := d.snapshot()
	key := uuid.NewString()
	release := d.accept(config, key, "configure", `{"policy":"skip-best"}`)
	arrival := d.accept(s, uuid.NewString(), "submit", `{"name":"arrival","gpus":1}`)
	start := make(chan struct{})
	done := make(chan error, 2)
	for range 2 {
		w := d.newStore(1)
		go func() {
			<-start
			done <- w.runCycle(d.ctx)
		}()
	}
	close(start)
	for range 2 {
		dbOK(t, <-done)
	}

	receipt := d.result(config, release.ID, http.StatusOK)
	newTask := d.result(s, arrival.ID, http.StatusCreated).Task
	after := d.snapshot()
	if receipt.Policy != "skip-best" || receipt.Revision == before.Revision || after.Policy != "skip-best" ||
		after.Revision == receipt.Revision {
		t.Fatal("the release and next submission did not commit in separate ordered revisions")
	}
	dbWantTask(t, dbTask(t, after, head.ID), "QUEUED", "", "CAPACITY")
	dbWantTask(t, dbTask(t, after, small.ID), "RUNNING", "node-b", "")
	dbWantSlots(t, after, a.ID, 0, 1, 2)
	dbWantSlots(t, after, newTask.ID, 3)
	dbWantSlots(t, after, small.ID, 0, 1)
	dbCheckSnapshot(t, after)

	replayed := d.accept(config, key, "configure", `{"policy":"skip-best"}`)
	if replayed.ID != release.ID || replayed.State != "APPLIED" ||
		d.result(config, replayed.ID, http.StatusOK).Revision != receipt.Revision {
		t.Fatal("same release key recomputed its receipt")
	}
	if got := d.apply(config, "configure", `{"policy":"skip-best"}`, http.StatusOK); got.Revision != after.Revision {
		t.Fatal("setting the already effective policy changed the revision")
	}
	d.apply(config, "configure", `{"policy":"strict-best"}`, http.StatusOK)
	rollback := d.snapshot()
	if rollback.Policy != "strict-best" || rollback.Revision == after.Revision {
		t.Fatal("strategy rollback did not apply")
	}
	for _, id := range []string{a.ID, small.ID, newTask.ID} {
		if !slices.Equal(dbSlots(after, id), dbSlots(rollback, id)) {
			t.Fatalf("policy rollback moved task %s", id)
		}
	}
	dbCheckSnapshot(t, rollback)
}

func TestPostgresA11ClusterAndTenantIsolation(t *testing.T) {
	d := newDBFixture(t)
	local, otherTenant, otherCluster := d.store, d.store, d.newStore(1)
	otherTenant.Tenant = "other-tenant"
	otherCluster.Cluster = "other-cluster"
	d.exec(`INSERT INTO cluster (id) VALUES ('other-cluster');
		INSERT INTO nodes (cluster_id,name) SELECT 'other-cluster',name FROM nodes WHERE cluster_id='local';
		INSERT INTO gpu_slots (cluster_id,node,slot)
		SELECT 'other-cluster',node,slot FROM gpu_slots WHERE cluster_id='local'`)
	key := uuid.NewString()
	const payload = `{"name":"same key in different scopes","gpus":2}`
	first := d.accept(local, key, "submit", payload)
	second := d.accept(otherTenant, key, "submit", payload)
	remote := d.accept(otherCluster, key, "submit", payload)
	if first.ID == second.ID || first.ID == remote.ID || second.ID == remote.ID {
		t.Fatal("idempotency leaked across a cluster or tenant boundary")
	}
	held := d.begin()
	_, err := held.Exec(d.ctx, `SELECT id FROM cluster WHERE id='local' FOR NO KEY UPDATE`)
	dbOK(t, err)
	dbOK(t, otherCluster.runCycle(d.ctx))
	dbOK(t, held.Commit(d.ctx))
	dbOK(t, local.runCycle(d.ctx))
	dbOK(t, otherTenant.runCycle(d.ctx))
	localTask := d.result(local, first.ID, http.StatusCreated).Task
	otherTask := d.result(otherTenant, second.ID, http.StatusCreated).Task
	remoteTask := d.result(otherCluster, remote.ID, http.StatusCreated).Task
	dbWantTask(t, localTask, "RUNNING", "node-b", "")
	dbWantTask(t, otherTask, "RUNNING", "node-a", "")
	dbWantTask(t, remoteTask, "RUNNING", "node-b", "")
	dbWantSlots(t, d.snapshot(), localTask.ID, 0, 1)
	view, err := otherCluster.snapshot(d.ctx, snapshotQuery{})
	dbOK(t, err)
	dbWantSlots(t, view.(snapshotView), remoteTask.ID, 0, 1)
	dbCheckSnapshot(t, view.(snapshotView))

	if got := d.submit(local, "rest of node-a", 2, nil); got.Node == nil || *got.Node != "node-a" {
		t.Fatal("could not allocate the remaining shared node-a slots")
	}
	dbWantTask(t, d.submit(otherTenant, "no capacity", 1, nil), "QUEUED", "", "CAPACITY")
	for _, s := range []Store{otherTenant, otherCluster} {
		if _, err := s.operation(d.ctx, first.ID); !errors.Is(err, errMissing) {
			t.Fatalf("foreign receipt was disclosed: %v", err)
		}
		if got := d.action(s, "cancel", localTask.ID, http.StatusNotFound); got.Code != "TASK_NOT_FOUND" {
			t.Fatal("foreign task was visible to the action")
		}
	}
	snap := d.snapshot()
	hidden := 0
	for _, node := range snap.Nodes {
		for _, slot := range node.Slots {
			if slot.Occupied {
				if slot.TaskID != nil {
					t.Fatal("hidden owner had a visible task ID")
				}
				hidden++
			}
		}
	}
	if hidden != 2 || len(snap.Tasks) != 2 {
		t.Fatalf("redaction returned %d hidden occupied slots and %d visible tasks", hidden, len(snap.Tasks))
	}
	dbWantSlots(t, snap, localTask.ID, 0, 1)
}

func TestPostgresA12InvariantsRejectBadState(t *testing.T) {
	t.Run("constraints and incomplete allocations", func(t *testing.T) {
		d := newDBFixture(t)
		s := d.store
		a := d.submit(s, "A", 4, nil)
		d.submit(s, "B", 1, nil)
		queued := d.submit(s, "queued", 2, nil)
		const insert = `INSERT INTO allocations (cluster_id,node,slot,task_id) VALUES ('local',$1,$2,$3::text::bigint)`
		for _, bad := range []struct {
			node, task, code string
			slot             int
		}{
			{"node-a", a.ID, "23503", 4},
			{"node-a", a.ID, "23505", 0},
			{"node-b", a.ID, "23503", 1},
			{"node-b", queued.ID, "23503", 1},
		} {
			_, err := s.Pool.Exec(d.ctx, insert, bad.node, bad.slot, bad.task)
			dbSQLState(t, err, bad.code)
		}
		d.exec(`DELETE FROM allocations WHERE cluster_id='local' AND node='node-a' AND slot=3`)
		op := d.accept(s, uuid.NewString(), "complete", dbTarget(a.ID))
		baseline := d.snapshot().Revision
		worker := d.newStore(1)
		_, err := worker.runWorkerCycle(d.ctx, true, workerLockTimeout)
		if err == nil || !strings.Contains(err.Error(), "has 3 assigned slots; requested 4") {
			t.Fatalf("startup did not reject missing allocation: %v", err)
		}
		if err := worker.runCycle(d.ctx); err == nil || !strings.Contains(err.Error(), "release slots affected 3 rows; expected 4") {
			t.Fatalf("write path did not reject a short release: %v", err)
		}
		d.pending(s, op.ID)
		snap := d.snapshot()
		dbWantSlots(t, snap, a.ID, 0, 1, 2)
		if snap.Revision != baseline || dbTask(t, snap, a.ID).Status != "RUNNING" {
			t.Fatal("invariant failure altered committed task state")
		}
	})

	t.Run("short placement rolls back", func(t *testing.T) {
		d := newDBFixture(t)
		s := d.store
		op := d.accept(s, uuid.NewString(), "submit", `{"name":"short placement","gpus":2}`)
		d.exec(`CREATE FUNCTION omit_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RETURN NULL; END; $$;
			CREATE TRIGGER omit_allocation BEFORE INSERT ON allocations FOR EACH ROW WHEN (NEW.slot=1)
			EXECUTE FUNCTION omit_allocation()`)
		err := s.runCycle(d.ctx)
		if err == nil || !strings.Contains(err.Error(), "assign slots affected 1 rows; expected 2") {
			t.Fatalf("short placement was not rejected: %v", err)
		}
		d.pending(s, op.ID)
		if snap := d.snapshot(); len(snap.Tasks) != 0 || snap.Revision != "0" {
			t.Fatal("short placement leaked task or revision")
		}
		d.exec(`DROP TRIGGER omit_allocation ON allocations`)
		dbOK(t, s.runCycle(d.ctx))
		task := d.result(s, op.ID, http.StatusCreated).Task
		snap := d.snapshot()
		dbWantSlots(t, snap, task.ID, 0, 1)
		dbCheckSnapshot(t, snap)
	})

	t.Run("unsupported command preserves order and evidence", func(t *testing.T) {
		d := newDBFixture(t)
		s := d.store
		var poisoned string
		dbOK(t, s.Pool.QueryRow(d.ctx, `INSERT INTO operations (cluster_id,tenant_id,key,kind,payload_version,payload)
			VALUES ('local','local',$1,'submit',2,'{"name":"incompatible","gpus":1}') RETURNING id::text`,
			uuid.NewString()).Scan(&poisoned))
		following := d.accept(s, uuid.NewString(), "submit", `{"name":"following","gpus":1}`)
		_, err := d.newStore(1).runWorkerCycle(d.ctx, true, workerLockTimeout)
		if err == nil || !strings.Contains(err.Error(), "unsupported payload version 2") ||
			!strings.Contains(err.Error(), poisoned) || retryableWorkerError(err) {
			t.Fatalf("incompatible command was not surfaced as a hard error: %v", err)
		}
		d.pending(s, poisoned)
		d.pending(s, following.ID)
		if snap := d.snapshot(); snap.Revision != "0" || len(snap.Tasks) != 0 {
			t.Fatal("incompatible command allowed later work to advance")
		}
	})
}

func TestPostgresCapacityUsesTopologyAndGeneration(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	for _, payload := range []string{
		`{"name":"bad","gpus":0}`, `{"name":"bad","gpus":-1}`, `{"name":"bad","gpus":1.5}`,
		`{"name":"bad","gpus":5}`, `{"name":"bad","gpus":6}`, `{"name":"  ","gpus":1}`,
	} {
		res := dbHTTP(s, http.MethodPost, "/api/v1/tasks", payload, uuid.NewString(), d.generation)
		if res.Code != http.StatusBadRequest {
			t.Fatalf("invalid submission %s returned %d: %s", payload, res.Code, res.Body)
		}
	}
	res := dbHTTP(s, http.MethodPost, "/api/v1/tasks", `{"name":"stale","gpus":5}`, uuid.NewString(), uuid.NewString())
	if res.Code != http.StatusConflict {
		t.Fatalf("stale generation was hidden by the smaller topology: %d %s", res.Code, res.Body)
	}
	if snap := d.snapshot(); snap.OldestPendingAt != nil || len(snap.Tasks) != 0 {
		t.Fatal("invalid submission wrote a command or task")
	}
	d.exec(`DELETE FROM gpu_slots WHERE cluster_id='local';
		DELETE FROM nodes WHERE cluster_id='local';
		INSERT INTO nodes (cluster_id,name) VALUES ('local','eight'),('local','three'),('local','one');
		INSERT INTO gpu_slots (cluster_id,node,slot)
		SELECT 'local',name,slot FROM (VALUES ('eight',8),('three',3),('one',1)) AS specs(name,count)
		CROSS JOIN LATERAL generate_series(0,specs.count-1) AS slots(slot)`)
	capacity, err := s.capacityForGeneration(d.ctx, d.generation)
	dbOK(t, err)
	if capacity != 8 {
		t.Fatalf("capacity from 8+3+1 topology = %d, want 8", capacity)
	}
	task := d.submit(s, "needs eight", 8, nil)
	dbWantTask(t, task, "RUNNING", "eight", "")
	snap := d.snapshot()
	dbWantSlots(t, snap, task.ID, 0, 1, 2, 3, 4, 5, 6, 7)
	dbCheckSnapshot(t, snap)
}

func TestPostgresRuntimeRoles(t *testing.T) {
	d := newDBFixture(t)
	withRole := func(role, tenant string) Store {
		cfg := d.config.Copy()
		cfg.MaxConns = 1
		cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, `SET ROLE `+pgx.Identifier{role}.Sanitize())
			return err
		}
		pool, err := pgxpool.NewWithConfig(d.ctx, cfg)
		dbOK(t, err)
		t.Cleanup(pool.Close)
		if err := pool.Ping(d.ctx); err != nil {
			t.Fatalf("integration database login must be able to SET ROLE %s: %v", role, err)
		}
		return Store{Pool: pool, Cluster: "local", Tenant: tenant}
	}
	api := withRole("platform_api", "local")
	worker := withRole("platform_worker", "local")
	config := withRole("platform_configure", "system")

	op := d.accept(api, uuid.NewString(), "submit", `{"name":"API accepted","gpus":2}`)
	release := d.accept(config, uuid.NewString(), "configure", `{"policy":"strict-best"}`)
	dbOK(t, worker.runCycle(d.ctx))
	dbOK(t, worker.runCycle(d.ctx))
	task := d.result(api, op.ID, http.StatusCreated).Task
	if d.result(config, release.ID, http.StatusOK).Policy != "strict-best" {
		t.Fatal("configuration role failed to activate the policy")
	}
	view, err := api.snapshot(d.ctx, snapshotQuery{})
	dbOK(t, err)
	dbWantSlots(t, view.(snapshotView), task.ID, 0, 1)
	if _, err := api.operation(d.ctx, release.ID); !errors.Is(err, errMissing) {
		t.Fatalf("API read a system receipt: %v", err)
	}
	if _, err := config.operation(d.ctx, op.ID); !errors.Is(err, errMissing) {
		t.Fatalf("configure read a business receipt: %v", err)
	}

	for _, attempt := range []struct {
		store Store
		sql   string
	}{
		{api, `UPDATE tasks SET status='CANCELED'`},
		{api, `DELETE FROM allocations`},
		{api, `INSERT INTO operations (cluster_id,tenant_id,key,kind,payload)
			VALUES ('local','system',gen_random_uuid(),'configure','{"policy":"skip-first"}')`},
		{api, `INSERT INTO operations (cluster_id,tenant_id,key,kind,payload,state)
			VALUES ('local','local',gen_random_uuid(),'submit','{}','PENDING')`},
		{config, `UPDATE cluster SET policy='skip-first'`},
		{config, `INSERT INTO operations (cluster_id,tenant_id,key,kind,payload)
			VALUES ('local','local',gen_random_uuid(),'submit','{"name":"bad","gpus":1}')`},
		{worker, `UPDATE operations SET payload='{}'`},
		{worker, `INSERT INTO gpu_slots (cluster_id,node,slot) VALUES ('local','node-a',4)`},
	} {
		_, err := attempt.store.Pool.Exec(d.ctx, attempt.sql)
		dbSQLState(t, err, "42501")
	}
	dbCheckSnapshot(t, d.snapshot())
}
