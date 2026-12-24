// Package scheduler makes deterministic, single-node GPU placement decisions.
package scheduler

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

const (
	SkipBest   = "skip-best"
	SkipFirst  = "skip-first"
	StrictBest = "strict-best"
)

type Node struct {
	Name        string
	Free        []int
	Maintenance bool // Blocks new placements even when slots are free.
}

type Job struct {
	ID   int64
	GPUs int
}

type Placement struct {
	ID    int64
	Node  string
	Slots []int
}

type policyRules struct {
	stopOnNoFit bool
	// A nil preference selects the first fitting node. A tie keeps the first
	// node by name; a preference only compares nodes that already fit.
	prefer func(candidate, incumbent int) bool
}

func rulesFor(name string) (policyRules, bool) {
	bestFit := func(candidate, incumbent int) bool { return candidate < incumbent }
	switch name {
	case SkipBest:
		return policyRules{prefer: bestFit}, true
	case SkipFirst:
		return policyRules{}, true
	case StrictBest:
		return policyRules{stopOnNoFit: true, prefer: bestFit}, true
	default:
		return policyRules{}, false
	}
}

func ValidPolicy(name string) bool {
	_, ok := rulesFor(name)
	return ok
}

// Plan places jobs in ID order using the requested policy, without modifying or
// sharing mutable storage with its inputs. Callers must reject unknown policies
// before applying a plan; an unknown policy produces no placements.
func Plan(nodes []Node, jobs []Job, policy string) []Placement {
	rules, ok := rulesFor(policy)
	if !ok {
		return nil
	}
	return plan(nodes, jobs, rules)
}

func plan(nodes []Node, jobs []Job, rules policyRules) []Placement {
	if len(jobs) == 0 {
		return nil
	}

	type availableNode struct {
		Node
		owned bool
	}
	var available []availableNode
	for _, node := range nodes {
		if !node.Maintenance && len(node.Free) > 0 {
			available = append(available, availableNode{Node: node})
		}
	}
	if len(available) == 0 {
		return nil
	}
	slices.SortFunc(available, func(a, b availableNode) int { return strings.Compare(a.Name, b.Name) })
	byID := func(a, b Job) int { return cmp.Compare(a.ID, b.ID) }
	if !slices.IsSortedFunc(jobs, byID) {
		jobs = slices.Clone(jobs)
		slices.SortFunc(jobs, byID)
	}

	var placements []Placement
	for _, job := range jobs {
		if job.GPUs <= 0 {
			continue
		}
		best := -1
		for i := range available {
			free := len(available[i].Free)
			if free < job.GPUs {
				continue
			}
			if best == -1 || rules.prefer(free, len(available[best].Free)) {
				best = i
			}
			if rules.prefer == nil {
				break
			}
		}
		if best == -1 {
			if rules.stopOnNoFit {
				break
			}
			continue
		}

		node := &available[best]
		if !node.owned && !slices.IsSorted(node.Free) {
			node.Free = slices.Clone(node.Free)
			slices.Sort(node.Free)
			node.owned = true
		}
		slots := node.Free[:job.GPUs:job.GPUs]
		if !node.owned {
			slots = slices.Clone(slots)
		}
		placements = append(placements, Placement{ID: job.ID, Node: node.Name, Slots: slots})
		node.Free = node.Free[job.GPUs:]
		if len(node.Free) == 0 {
			available = slices.Delete(available, best, best+1)
			if len(available) == 0 {
				break
			}
		}
	}
	return placements
}

// ValidatePlan independently checks that each placement consumes exactly one
// queued job's demand, all from distinct available slots on one node.
func ValidatePlan(nodes []Node, jobs []Job, plan []Placement) error {
	if len(plan) == 0 {
		return nil
	}
	jobsToPlace := make(map[int64]int, len(plan))
	slotsToPlace := make(map[string]map[int]struct{})
	for _, placement := range plan {
		if _, exists := jobsToPlace[placement.ID]; exists {
			return fmt.Errorf("job %d is placed more than once", placement.ID)
		}
		if len(placement.Slots) == 0 {
			return fmt.Errorf("job %d is placed without slots", placement.ID)
		}
		jobsToPlace[placement.ID] = len(placement.Slots)

		slots := slotsToPlace[placement.Node]
		if slots == nil {
			slots = make(map[int]struct{}, len(placement.Slots))
			slotsToPlace[placement.Node] = slots
		}
		for _, slot := range placement.Slots {
			if _, exists := slots[slot]; exists {
				return fmt.Errorf("node %q slot %d is placed more than once", placement.Node, slot)
			}
			slots[slot] = struct{}{}
		}
	}

	for _, job := range jobs {
		if slots, exists := jobsToPlace[job.ID]; exists {
			if slots != job.GPUs {
				return fmt.Errorf("job %d needs %d slots but was placed with %d", job.ID, job.GPUs, slots)
			}
			delete(jobsToPlace, job.ID)
			if len(jobsToPlace) == 0 {
				break
			}
		}
	}
	for _, placement := range plan {
		if _, missing := jobsToPlace[placement.ID]; missing {
			return fmt.Errorf("job %d is not queued", placement.ID)
		}
	}

	for _, node := range nodes {
		if slots, exists := slotsToPlace[node.Name]; exists {
			if node.Maintenance {
				return fmt.Errorf("node %q is under maintenance", node.Name)
			}
			for _, slot := range node.Free {
				delete(slots, slot)
				if len(slots) == 0 {
					break
				}
			}
		}
	}
	for _, placement := range plan {
		for _, slot := range placement.Slots {
			if _, unavailable := slotsToPlace[placement.Node][slot]; unavailable {
				return fmt.Errorf("node %q slot %d is not free", placement.Node, slot)
			}
		}
	}
	return nil
}

// WaitReason classifies a still-queued job after a round of scheduling.
func WaitReason(totalFree, largestFree, gpus int) string {
	if totalFree < gpus {
		return "CAPACITY"
	}
	if largestFree < gpus {
		return "FRAGMENTED"
	}
	return "HEAD_BLOCKED"
}
