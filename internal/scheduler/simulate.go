package scheduler

import (
	"container/heap"
	"slices"
)

type replayResult struct {
	Workload string        `json:"workload"`
	Policy   string        `json:"policy"`
	Horizon  int64         `json:"horizon"`
	GPUSlots int           `json:"gpuSlots"`
	Timeline []replayEvent `json:"timeline"`
	Tasks    []replayTask  `json:"tasks"`
	Metrics  replayMetrics `json:"metrics"`
}

type replayEvent struct {
	At     int64  `json:"at"`
	Kind   string `json:"kind"`
	TaskID int64  `json:"taskId"`
	Node   string `json:"node,omitempty"`
	Slots  []int  `json:"slots,omitempty"`
	Reason string `json:"reason,omitempty"`
}

type replayTask struct {
	ID              int64  `json:"id"`
	Sequence        int64  `json:"sequence"`
	GPUs            int    `json:"gpus"`
	ArrivalSeconds  int64  `json:"arrivalSeconds"`
	DurationSeconds int64  `json:"durationSeconds"`
	StartedAt       *int64 `json:"startedAt"`
	FinishedAt      *int64 `json:"finishedAt"`
	WaitSeconds     *int64 `json:"waitSeconds"`
}

type replayWait struct {
	TaskID      int64  `json:"taskId"`
	WaitSeconds *int64 `json:"waitSeconds"`
}

type replayMetrics struct {
	AllocatedGPUSeconds   float64      `json:"allocatedGpuSeconds"`
	AllocationRate        float64      `json:"allocationRate"`
	MeanWaitSeconds       *float64     `json:"meanWaitSeconds"`
	MaxWaitSeconds        *int64       `json:"maxWaitSeconds"`
	FourGPUWaits          []replayWait `json:"fourGpuWaits"`
	NotStarted            int          `json:"notStarted"`
	ArrivalsOutsideWindow int          `json:"arrivalsOutsideWindow"`
	FragmentedSeconds     int64        `json:"fragmentedSeconds"`
	HeadBlockedSeconds    int64        `json:"headBlockedSeconds"`
	AllDoneAt             *int64       `json:"allDoneAt"`
	Truncated             bool         `json:"truncated"`
}

type completion struct {
	at int64
	Placement
}

type completionHeap []completion

func (h completionHeap) Len() int { return len(h) }
func (h completionHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].ID < h[j].ID
}
func (h completionHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *completionHeap) Push(x any)   { *h = append(*h, x.(completion)) }
func (h *completionHeap) Pop() any {
	last := len(*h) - 1
	x := (*h)[last]
	(*h)[last] = completion{}
	*h = (*h)[:last]
	return x
}

type simulation struct {
	result         replayResult
	nodes          []Node
	nodeIndex      map[string]int
	free           int
	queue          []Job
	completions    completionHeap
	completed      int
	lastCompletion int64
}

func simulate(w workload, policy string) (replayResult, error) {
	s := simulation{
		result: replayResult{
			Workload: w.name, Policy: policy, Horizon: w.horizon,
			Timeline: []replayEvent{}, Tasks: []replayTask{},
		},
		nodes:     make([]Node, len(w.nodes)),
		nodeIndex: make(map[string]int, len(w.nodes)),
	}
	for i, node := range w.nodes {
		s.nodes[i] = Node{Name: node.Name, Free: slices.Clone(node.Free)}
		s.nodeIndex[node.Name] = i
		s.free += len(node.Free)
	}
	s.result.GPUSlots = s.free

	var now int64
	for s.completed < len(w.arrivals) {
		next := w.horizon
		arrived := len(s.result.Tasks)
		if arrived < len(w.arrivals) {
			next = min(next, w.arrivals[arrived].at)
		}
		if len(s.completions) > 0 {
			next = min(next, s.completions[0].at)
		}
		s.account(next - now)
		now = next
		completed := s.release(now)
		// Count runs whose deadline is exactly H as complete, but do not
		// start jobs or accept arrivals at H (outside the observation window).
		if now == w.horizon {
			break
		}
		if completed {
			if err := s.place(now); err != nil {
				return replayResult{}, err
			}
		}
		for arrived < len(w.arrivals) && w.arrivals[arrived].at == now {
			if err := s.submit(w.arrivals[arrived]); err != nil {
				return replayResult{}, err
			}
			arrived++
		}
	}
	s.summarize(len(w.arrivals))
	return s.result, nil
}

func (s *simulation) submit(a arrival) error {
	id := int64(len(s.result.Tasks)) + 1
	s.result.Tasks = append(s.result.Tasks, replayTask{
		ID: id, Sequence: a.sequence, GPUs: a.gpus, ArrivalSeconds: a.at, DurationSeconds: a.duration,
	})
	s.result.Timeline = append(s.result.Timeline, replayEvent{At: a.at, Kind: "submit", TaskID: id})
	s.queue = append(s.queue, Job{ID: id, GPUs: a.gpus})
	if err := s.place(a.at); err != nil {
		return err
	}
	if s.result.Tasks[id-1].StartedAt == nil {
		s.result.Timeline = append(s.result.Timeline, replayEvent{
			At: a.at, Kind: "queue", TaskID: id,
			Reason: WaitReason(s.free, largestNode(s.nodes), a.gpus),
		})
	}
	return nil
}

func (s *simulation) place(now int64) error {
	placements := Plan(s.nodes, s.queue, s.result.Policy)
	if err := ValidatePlan(s.nodes, s.queue, placements); err != nil {
		return err
	}
	if len(placements) == 0 {
		return nil
	}

	reason := "BEST_FIT"
	if s.result.Policy == SkipFirst {
		reason = "FIRST_FIT"
	}
	for _, placed := range placements {
		node := &s.nodes[s.nodeIndex[placed.Node]]
		node.Free = slices.DeleteFunc(node.Free, func(slot int) bool {
			_, occupied := slices.BinarySearch(placed.Slots, slot)
			return occupied
		})
		s.free -= len(placed.Slots)
		task := &s.result.Tasks[placed.ID-1]
		wait := now - task.ArrivalSeconds
		task.StartedAt, task.WaitSeconds = &now, &wait
		s.result.Timeline = append(s.result.Timeline, replayEvent{
			At: now, Kind: "start", TaskID: placed.ID, Node: placed.Node, Slots: placed.Slots, Reason: reason,
		})
		if task.DurationSeconds <= s.result.Horizon-now {
			heap.Push(&s.completions, completion{at: now + task.DurationSeconds, Placement: placed})
		}
	}
	s.queue = slices.DeleteFunc(s.queue, func(job Job) bool { return s.result.Tasks[job.ID-1].StartedAt != nil })
	return nil
}

func (s *simulation) release(now int64) bool {
	released := false
	for len(s.completions) > 0 && s.completions[0].at == now {
		done := heap.Pop(&s.completions).(completion)
		node := &s.nodes[s.nodeIndex[done.Node]]
		node.Free = append(node.Free, done.Slots...)
		s.free += len(done.Slots)
		s.result.Tasks[done.ID-1].FinishedAt = &now
		s.result.Timeline = append(s.result.Timeline, replayEvent{
			At: now, Kind: "complete", TaskID: done.ID, Node: done.Node, Slots: done.Slots,
		})
		s.completed++
		s.lastCompletion = now
		released = true
	}
	return released
}

func largestNode(nodes []Node) int {
	largest := 0
	for _, node := range nodes {
		largest = max(largest, len(node.Free))
	}
	return largest
}

func (s *simulation) account(seconds int64) {
	if seconds == 0 {
		return
	}
	m := &s.result.Metrics
	m.AllocatedGPUSeconds += float64(s.result.GPUSlots-s.free) * float64(seconds)
	if len(s.queue) == 0 || s.free == 0 {
		return
	}
	largest := largestNode(s.nodes)
	var fragmented, headBlocked bool
	for _, job := range s.queue {
		switch WaitReason(s.free, largest, job.GPUs) {
		case "FRAGMENTED":
			fragmented = true
		case "HEAD_BLOCKED":
			headBlocked = true
		}
		if fragmented && headBlocked {
			break
		}
	}
	if fragmented {
		m.FragmentedSeconds += seconds
	}
	if headBlocked {
		m.HeadBlockedSeconds += seconds
	}
}

func (s *simulation) summarize(arrivals int) {
	m := &s.result.Metrics
	m.AllocationRate = m.AllocatedGPUSeconds / (float64(s.result.GPUSlots) * float64(s.result.Horizon))
	m.ArrivalsOutsideWindow = arrivals - len(s.result.Tasks)
	m.FourGPUWaits = []replayWait{}
	m.Truncated = s.completed != arrivals
	if !m.Truncated {
		m.AllDoneAt = &s.lastCompletion
	}
	var waitSum float64
	var waitMax int64
	for _, task := range s.result.Tasks {
		if task.GPUs == 4 {
			m.FourGPUWaits = append(m.FourGPUWaits, replayWait{TaskID: task.ID, WaitSeconds: task.WaitSeconds})
		}
		if task.WaitSeconds == nil {
			m.NotStarted++
			continue
		}
		waitSum += float64(*task.WaitSeconds)
		waitMax = max(waitMax, *task.WaitSeconds)
	}
	if started := len(s.result.Tasks) - m.NotStarted; started > 0 {
		mean := waitSum / float64(started)
		m.MeanWaitSeconds, m.MaxWaitSeconds = &mean, &waitMax
	}
}
