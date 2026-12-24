package scheduler

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPlacement(t *testing.T) {
	nodes := defaultReplayNodes()
	queue := []Job{{3, 1}, {2, 2}, {1, 4}}
	got := Plan(nodes, queue, SkipBest)
	want := []Placement{{1, "node-a", []int{0, 1, 2, 3}}, {2, "node-b", []int{0, 1}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
	if err := ValidatePlan(nodes, queue, got); err != nil {
		t.Fatal(err)
	}
	got[0].Slots[0] = 99
	if !reflect.DeepEqual(nodes, defaultReplayNodes()) || queue[0].ID != 3 {
		t.Fatal("mutated input")
	}
	free := []Node{{Name: "node-a", Free: []int{0, 1, 2, 3}}}
	if p := Plan(free, queue[:1], SkipBest); !reflect.DeepEqual(p, []Placement{{3, "node-a", []int{0}}}) {
		t.Fatal(p)
	}
}

func TestNodeMaintenanceRecovery(t *testing.T) {
	for _, policy := range []string{SkipBest, SkipFirst, StrictBest} {
		t.Run(policy, func(t *testing.T) {
			nodes := []Node{
				{Name: "node-a"}, // All four slots are occupied.
				{Name: "node-b", Free: []int{0, 1}, Maintenance: true},
			}
			jobs := []Job{{ID: 3, GPUs: 1}}
			during := Plan(nodes, jobs, policy)
			if err := ValidatePlan(nodes, jobs, during); err != nil {
				t.Fatal(err)
			}
			if !nodes[1].Maintenance || !reflect.DeepEqual(nodes[1].Free, []int{0, 1}) ||
				jobs[0] != (Job{ID: 3, GPUs: 1}) {
				t.Fatalf("mutated inputs: nodes=%v jobs=%v", nodes, jobs)
			}

			nodes[1].Maintenance = false
			after := Plan(nodes, jobs, policy)
			if err := ValidatePlan(nodes, jobs, after); err != nil {
				t.Fatal(err)
			}
			want := []Placement{{ID: 3, Node: "node-b", Slots: []int{0}}}
			if len(during) != 0 || !reflect.DeepEqual(after, want) {
				t.Fatalf("during maintenance=%v, after recovery=%v, want none then %v", during, after, want)
			}
		})
	}
}

func TestMaintenanceOnlyExcludesMarkedNodes(t *testing.T) {
	nodes := defaultReplayNodes()
	nodes[1].Maintenance = true
	jobs := []Job{{ID: 3, GPUs: 1}}
	unsafe := []Placement{{ID: 3, Node: "node-b", Slots: []int{0}}}
	if ValidatePlan(nodes, jobs, unsafe) == nil {
		t.Fatal("accepted placement on a node under maintenance")
	}
	want := []Placement{{ID: 3, Node: "node-a", Slots: []int{0}}}
	if got := Plan(nodes, jobs, SkipBest); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if err := ValidatePlan(nodes, jobs, want); err != nil {
		t.Fatal(err)
	}
	nodes[0].Maintenance = true
	if got := Plan(nodes, jobs, SkipBest); len(got) != 0 {
		t.Fatalf("placed jobs with all nodes under maintenance: %v", got)
	}
}

func TestIrregularTopology(t *testing.T) {
	nodes := []Node{
		{Name: "z", Free: []int{8, 3, 4}},
		{Name: "a", Free: []int{6, 2, 1}},
		{Name: "big", Free: []int{0, 1, 2, 3, 4, 5, 6, 7}},
	}
	jobs := []Job{{1, 2}, {2, 8}, {3, 4}, {4, 2}}
	got := Plan(nodes, jobs, SkipBest)
	want := []Placement{{1, "a", []int{1, 2}}, {2, "big", []int{0, 1, 2, 3, 4, 5, 6, 7}}, {4, "z", []int{3, 4}}}
	if !reflect.DeepEqual(got, want) || nodes[1].Free[0] != 6 {
		t.Fatal(got, nodes)
	}
	if strict := Plan(nodes, jobs, StrictBest); !reflect.DeepEqual(strict, want[:2]) {
		t.Fatal(strict)
	}
	more := plan(nodes, jobs[:1], policyRules{prefer: func(a, b int) bool { return a > b }})
	if len(more) != 1 || more[0].Node != "big" {
		t.Fatal(more)
	}
}

func TestRejectUnsafePlans(t *testing.T) {
	jobs := []Job{{1, 2}, {2, 1}}
	for _, p := range [][]Placement{
		{{1, "node-b", []int{0, 1}}, {2, "node-b", []int{0}}},
		{{1, "node-a", []int{0, 0}}}, {{1, "node-a", []int{1}}},
		{{1, "node-b", []int{0, 2}}}, {{3, "node-a", []int{0}}},
		{{2, "node-a", []int{0}}, {2, "node-b", []int{0}}},
	} {
		if ValidatePlan(defaultReplayNodes(), jobs, p) == nil {
			t.Errorf("accepted %v", p)
		}
	}
}

func TestReplayComparisons(t *testing.T) {
	var out bytes.Buffer
	if err := Replay(nil, &out); err != nil {
		t.Fatal(err)
	}
	// Wait seconds for the job affected by fragmentation, queue order or starvation.
	want := map[string][3]int64{"B1": {0, 9, 0}, "B2": {0, 0, 8}, "B3": {21, 99, 3}, "B4": {8, 0, 8}}
	index := map[string]int{SkipBest: 0, SkipFirst: 1, StrictBest: 2}
	decoder := json.NewDecoder(&out)
	seen := map[[2]string]bool{}
	for decoder.More() {
		var r replayResult
		if err := decoder.Decode(&r); err != nil {
			t.Fatal(err)
		}
		seen[[2]string{r.Workload, r.Policy}] = true
		if r.Metrics.Truncated || r.Metrics.AllocationRate > 1 {
			t.Fatal(r)
		}
		if durations, ok := want[r.Workload]; ok {
			i := 2
			if r.Workload == "B1" {
				i = 1
			}
			if got := r.Tasks[i].WaitSeconds; got == nil || *got != durations[index[r.Policy]] {
				t.Errorf("%s %s: %v", r.Workload, r.Policy, r.Tasks)
			}
		} else if r.Timeline[1].Node != "node-a" || r.Timeline[1].Slots[0] != 1 {
			t.Error(r.Timeline)
		}
		if r.Workload == "B1" && r.Policy == SkipFirst && r.Metrics.FragmentedSeconds != 9 {
			t.Error(r.Metrics)
		}
		if r.Workload == "B2" && r.Policy == StrictBest && r.Metrics.HeadBlockedSeconds != 8 {
			t.Error(r.Metrics)
		}
	}
	for w := range want {
		for policy := range index {
			if !seen[[2]string{w, policy}] {
				t.Errorf("missing %s %s", w, policy)
			}
		}
	}
}

func TestWindowBoundary(t *testing.T) {
	p := filepath.Join(t.TempDir(), "load.json")
	for _, input := range []string{`{"events":[[0,1,5,2]]}`, `{"events":[[0,1,1,1],[0,1,2,1]]}`, `{"events":[[0,1,null,2]]}`} {
		if err := os.WriteFile(p, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadWorkload(p); err == nil {
			t.Fatal(input)
		}
	}
	w := workload{nodes: []Node{{Name: "a", Free: []int{0}}}, arrivals: []arrival{{0, 1, 1, 5}, {1, 2, 1, 3}, {5, 3, 1, 2}}, horizon: 5}
	r, err := simulate(w, SkipBest)
	if err != nil {
		t.Fatal(err)
	}
	if r.Metrics.NotStarted != 1 || r.Metrics.ArrivalsOutsideWindow != 1 || !r.Metrics.Truncated || r.Metrics.AllocationRate != 1 || r.Tasks[1].WaitSeconds != nil || r.Tasks[0].FinishedAt == nil {
		t.Fatal(r)
	}
}
