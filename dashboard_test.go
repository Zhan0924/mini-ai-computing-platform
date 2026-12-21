//go:build integration

package main

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
)

func readView[T any](t *testing.T, s Store, path string) T {
	t.Helper()
	res := dbHTTP(s, http.MethodGet, apiPrefix+path, "", "", "")
	if res.Code != http.StatusOK {
		t.Fatalf("GET %s: %d %s", path, res.Code, res.Body)
	}
	var v T
	dbOK(t, json.Unmarshal(res.Body.Bytes(), &v))
	return v
}

func TestDashboardVersionIncludesLiveBacklog(t *testing.T) {
	d := newDBFixture(t)
	const path = "/snapshot?view=dashboard"
	conditional := path + "&generation=" + d.generation + "&since=0"
	d.accept(d.store, uuid.NewString(), "cancel", dbTarget("999"))
	v := readView[map[string]any](t, d.store, conditional)
	if v["unchanged"] != true || v["oldestPendingAt"] == nil || v["serverTime"] == nil || v["revision"] != "0" {
		t.Fatal(v)
	}
	for _, field := range []string{"tasks", "nodes", "history"} {
		if _, ok := v[field]; ok {
			t.Fatalf("unchanged returned %s", field)
		}
	}
	dbOK(t, d.store.runCycle(d.ctx))
	cleared := readView[unchangedView](t, d.store, conditional)
	if !cleared.Unchanged || cleared.OldestPendingAt != nil || cleared.Revision != "0" {
		t.Fatal(cleared)
	}
	d.exec("UPDATE cluster SET generation=gen_random_uuid()")
	fresh := readView[snapshotView](t, d.store, conditional)
	if fresh.Generation == d.generation || fresh.History == nil || fresh.History.Tasks == nil || len(fresh.Nodes) != 2 {
		t.Fatal(fresh)
	}
	stale := dbHTTP(d.store, "GET", apiPrefix+"/history?generation="+d.generation+"&before=1", "", "", "")
	checkAPIError(t, stale, 409, "GENERATION_MISMATCH")
}

func TestDashboardHistoryCursorAndActiveBoundary(t *testing.T) {
	d := newDBFixture(t)
	s := d.store
	d.exec("ALTER TABLE tasks ALTER COLUMN id RESTART WITH 9007199254740993")
	const dashboard = "/snapshot?view=dashboard"
	pageURL := "/history?generation=" + d.generation
	old := d.submit(s, "old", 1, nil)
	d.action(s, "complete", old.ID, 200)
	foreign := s
	foreign.Tenant = "other"
	other := d.submit(foreign, "hidden", 1, nil)
	d.action(foreign, "cancel", other.ID, 200)
	for range historyPageSize - 1 {
		x := d.submit(s, "done", 1, nil)
		d.action(s, "cancel", x.ID, 200)
	}
	exact := readView[historyView](t, s, pageURL)
	if len(exact.Tasks) != historyPageSize || exact.NextBefore != nil || exact.Tasks[historyPageSize-1].ID != old.ID {
		t.Fatal(exact)
	}
	full := d.submit(s, "train", 4, nil)
	waiting := d.submit(s, "queued", 4, nil)
	canceled := d.submit(s, "cancel queued", 4, nil)
	d.action(s, "cancel", canceled.ID, 200)
	v := readView[snapshotView](t, s, dashboard+"&generation="+d.generation+"&since="+exact.Revision)
	if len(v.Tasks) != 2 || v.History == nil || len(v.History.Tasks) != historyPageSize || v.History.NextBefore == nil {
		t.Fatal(v)
	}
	dbWantTask(t, dbTask(t, v, full.ID), "RUNNING", "node-a", "")
	dbWantTask(t, dbTask(t, v, waiting.ID), "QUEUED", "", "CAPACITY")
	if v.History.Tasks[0].ID != canceled.ID || *v.History.NextBefore != v.History.Tasks[historyPageSize-1].ID {
		t.Fatal(v.History)
	}
	// A concurrent completion at the head must not shift the next page.
	d.action(s, "complete", full.ID, 200)
	tail := readView[historyView](t, s, pageURL+"&before="+*v.History.NextBefore)
	if len(tail.Tasks) != 1 || tail.Tasks[0].ID != "9007199254740993" || tail.NextBefore != nil || tail.Generation != d.generation || tail.Revision == v.Revision {
		t.Fatal(tail)
	}
	if g := d.snapshot(); len(g.Tasks) != historyPageSize+3 {
		t.Fatal("full snapshot lost compatibility", g)
	}
}
