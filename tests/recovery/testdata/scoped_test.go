//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This file is overlaid into the platform package by run.py. Reuse the tagged
// database fixture and HTTP request helper, but run the scope checks at the
// HTTP boundary under runtime DB roles (A11 covers Store-level isolation).
func recoveryRoleStore(d *dbFixture, role, cluster, tenant string) Store {
	d.t.Helper()
	cfg := d.config.Copy()
	cfg.MaxConns = 1
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize())
		return err
	}
	pool, err := pgxpool.NewWithConfig(d.ctx, cfg)
	dbOK(d.t, err)
	d.t.Cleanup(pool.Close)
	dbOK(d.t, pool.Ping(d.ctx))
	return Store{Pool: pool, Cluster: cluster, Tenant: tenant}
}

type recoveryScope struct {
	t          *testing.T
	store      Store
	generation string
}

func recoveryAPI(d *dbFixture, cluster, tenant string) recoveryScope {
	d.t.Helper()
	a := recoveryScope{t: d.t, store: recoveryRoleStore(d, "platform_api", cluster, tenant)}
	a.generation = a.snapshot().Generation
	return a
}

func (a recoveryScope) request(method, path, body, key string, want int, dst any) string {
	a.t.Helper()
	response := dbHTTP(a.store, method, path, body, key, a.generation)
	location := response.Header().Get("Location")
	a.t.Logf("HTTP cluster=%s tenant=%s %s %s key=%s status=%d location=%q response=%s",
		a.store.Cluster, a.store.Tenant, method, path, key, response.Code, location, response.Body)
	if response.Code != want {
		a.t.Fatalf("%s %s: got %d, want %d", method, path, response.Code, want)
	}
	if dst != nil {
		dbOK(a.t, json.Unmarshal(response.Body.Bytes(), dst))
	}
	return location
}

func (a recoveryScope) snapshot() snapshotView {
	a.t.Helper()
	var view snapshotView
	a.request(http.MethodGet, "/api/v1/snapshot", "", "", http.StatusOK, &view)
	return view
}

func (a recoveryScope) accept(path, body, key string) string {
	a.t.Helper()
	var operation Operation
	location := a.request(http.MethodPost, path, body, key, http.StatusAccepted, &operation)
	if operation.ID == "" || operation.State != "PENDING" || operation.Result != nil ||
		location != "/api/v1/operations/"+operation.ID {
		a.t.Fatalf("unexpected accepted receipt %+v at %q", operation, location)
	}
	return operation.ID
}

func (a recoveryScope) result(id string, status int) dbResultBody {
	a.t.Helper()
	var operation Operation
	a.request(http.MethodGet, "/api/v1/operations/"+id, "", "", http.StatusOK, &operation)
	state := "APPLIED"
	if status >= http.StatusBadRequest {
		state = "REJECTED"
	}
	if operation.ID != id || operation.State != state || operation.Result == nil || operation.Result.StatusCode != status {
		a.t.Fatalf("receipt %s: got %+v, want %s/%d", id, operation, state, status)
	}
	var body dbResultBody
	dbOK(a.t, json.Unmarshal(operation.Result.Body, &body))
	return body
}

func recoverySQL(d *dbFixture, worker Store, label, query string) string {
	d.t.Helper()
	tx, err := worker.Pool.BeginTx(d.ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	dbOK(d.t, err)
	defer tx.Rollback(d.ctx)
	var result string
	dbOK(d.t, tx.QueryRow(d.ctx, query).Scan(&result))
	dbOK(d.t, tx.Commit(d.ctx))
	d.t.Logf("SQL %s: %s -> %s", label, query, result)
	return result
}

func TestRecoveryScopeCluster(t *testing.T) {
	d := newDBFixture(t)
	d.exec(`DELETE FROM gpu_slots WHERE node<>'node-a' OR slot<>0;
		DELETE FROM nodes WHERE name<>'node-a';
		INSERT INTO cluster(id) VALUES('other');
		INSERT INTO nodes(cluster_id,name) VALUES('other','node-a');
		INSERT INTO gpu_slots(cluster_id,node,slot) VALUES('other','node-a',0)`)
	a, b := recoveryAPI(d, "local", "test-tenant"), recoveryAPI(d, "other", "test-tenant")
	wa := recoveryRoleStore(d, "platform_worker", "local", "test-tenant")
	wb := recoveryRoleStore(d, "platform_worker", "other", "test-tenant")
	key := uuid.NewString()
	const payload = `{"name":"Same","gpus":1}`
	first := a.accept("/api/v1/tasks", payload, key)
	second := b.accept("/api/v1/tasks", payload, key)
	control := d.begin()
	_, err := control.Exec(d.ctx, `SELECT id FROM cluster WHERE id='local' FOR NO KEY UPDATE`)
	dbOK(t, err)
	dbOK(t, wb.runCycle(d.ctx))
	dbOK(t, control.Commit(d.ctx))
	dbOK(t, wa.runCycle(d.ctx))
	if first == second || a.generation == b.generation {
		t.Fatal("cluster scopes collided")
	}
	for _, pair := range []struct {
		scope recoveryScope
		id    string
	}{{a, first}, {b, second}} {
		result := pair.scope.result(pair.id, http.StatusCreated).Task
		view := pair.scope.snapshot()
		if len(view.Tasks) != 1 || view.Revision != "1" {
			t.Fatalf("unexpected scope snapshot: %+v", view)
		}
		dbWantTask(t, dbTask(t, view, result.ID), "RUNNING", "node-a", "")
		dbWantSlots(t, view, result.ID, 0)
	}
	b.request(http.MethodGet, "/api/v1/operations/"+first, "", "", http.StatusNotFound, nil)
	if got := recoverySQL(d, wa, "independent slot owners", `SELECT jsonb_agg(cluster_id ORDER BY cluster_id)::text
		FROM allocations WHERE node='node-a' AND slot=0`); got != `["local", "other"]` {
		t.Fatalf("both clusters should own their node-a slot 0, got %s", got)
	}
}

func TestRecoveryScopeTenant(t *testing.T) {
	d := newDBFixture(t)
	d.exec(`DELETE FROM gpu_slots WHERE node<>'node-a' OR slot<>0; DELETE FROM nodes WHERE name<>'node-a'`)
	a, b := recoveryAPI(d, "local", "test-tenant-a"), recoveryAPI(d, "local", "test-tenant-b")
	worker := recoveryRoleStore(d, "platform_worker", "local", "local")
	key := uuid.NewString()
	const payload = `{"name":"Shared","gpus":1}`
	first := a.accept("/api/v1/tasks", payload, key)
	dbOK(t, worker.runCycle(d.ctx))
	owner := a.result(first, http.StatusCreated).Task
	second := b.accept("/api/v1/tasks", payload, key)
	dbOK(t, worker.runCycle(d.ctx))
	waiting := b.result(second, http.StatusCreated).Task
	av, bv := a.snapshot(), b.snapshot()
	if first == second || len(av.Tasks) != 1 || len(bv.Tasks) != 1 || av.Revision != "2" || bv.Revision != "2" {
		t.Fatalf("tenant scopes did not share capacity without sharing tasks: A=%+v B=%+v", av, bv)
	}
	dbWantTask(t, dbTask(t, av, owner.ID), "RUNNING", "node-a", "")
	dbWantTask(t, dbTask(t, bv, waiting.ID), "QUEUED", "", "CAPACITY")
	dbWantSlots(t, av, owner.ID, 0)
	foreign := bv.Nodes[0].Slots[0]
	if !foreign.Occupied || foreign.TaskID != nil {
		t.Fatalf("incorrect visibility of foreign slot: %+v", foreign)
	}
	b.request(http.MethodGet, "/api/v1/operations/"+first, "", "", http.StatusNotFound, nil)
	for _, action := range []string{"complete", "cancel"} {
		id := b.accept("/api/v1/tasks/"+owner.ID+"/"+action, `{}`, uuid.NewString())
		dbOK(t, worker.runCycle(d.ctx))
		if got := b.result(id, http.StatusNotFound); got.Code != "TASK_NOT_FOUND" || got.Task.ID != "" {
			t.Fatalf("foreign %s disclosed an incumbent task: %+v", action, got)
		}
	}
	if latest := a.snapshot(); latest.Revision != "2" {
		t.Fatalf("foreign actions changed revision to %s", latest.Revision)
	}
	const ownerQuery = `SELECT jsonb_agg(task_id::text)::text FROM allocations`
	if got := recoverySQL(d, worker, "owner after foreign requests", ownerQuery); got != `["`+owner.ID+`"]` {
		t.Fatalf("foreign requests changed the existing owner: %s", got)
	}
	id := a.accept("/api/v1/tasks/"+owner.ID+"/complete", `{}`, uuid.NewString())
	dbOK(t, worker.runCycle(d.ctx))
	dbWantTask(t, a.result(id, http.StatusOK).Task, "COMPLETED", "node-a", "")
	view := b.snapshot()
	dbWantTask(t, dbTask(t, view, waiting.ID), "RUNNING", "node-a", "")
	dbWantSlots(t, view, waiting.ID, 0)
	if got := recoverySQL(d, worker, "owner after legitimate release", ownerQuery); got != `["`+waiting.ID+`"]` || view.Revision != "3" {
		t.Fatalf("expected only replacement owner at revision 3: owner=%s revision=%s", got, view.Revision)
	}
	if got := recoverySQL(d, worker, "terminal command states", `SELECT jsonb_agg(state ORDER BY seq)::text FROM operations`);
		got != `["APPLIED", "APPLIED", "REJECTED", "REJECTED", "APPLIED"]` {
		t.Fatalf("unexpected receipt history: %s", got)
	}
}
