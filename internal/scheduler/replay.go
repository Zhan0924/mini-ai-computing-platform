package scheduler

import (
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
)

type arrival struct {
	at       int64
	sequence int64
	gpus     int
	duration int64
}

type workload struct {
	name     string
	nodes    []Node
	arrivals []arrival
	horizon  int64
}

func defaultReplayNodes() []Node {
	return []Node{{Name: "node-a", Free: []int{0, 1, 2, 3}}, {Name: "node-b", Free: []int{0, 1}}}
}

func builtInWorkloads() []workload {
	defaultNodes := defaultReplayNodes()
	b3 := []arrival{{0, 1, 2, 100}, {0, 2, 1, 4}, {1, 3, 4, 5}}
	for i := int64(1); i <= 9; i++ {
		b3 = append(b3, arrival{2 * i, 3 + i, 1, 4})
	}
	tieNodes := []Node{{Name: "node-a", Free: []int{3, 1}}, {Name: "node-b", Free: []int{2, 0}}}
	tieArrivals := []arrival{{0, 1, 1, 2}}
	return []workload{
		{name: "B1", nodes: defaultNodes, arrivals: []arrival{{0, 1, 2, 10}, {1, 2, 4, 10}}, horizon: 30},
		{name: "B2", nodes: defaultNodes, arrivals: []arrival{{0, 1, 3, 10}, {1, 2, 4, 6}, {2, 3, 2, 4}}, horizon: 30},
		{name: "B3", nodes: defaultNodes, arrivals: b3, horizon: 110},
		{name: "B4", nodes: defaultNodes, arrivals: []arrival{{0, 1, 1, 10}, {1, 2, 3, 10}, {2, 3, 2, 10}}, horizon: 30},
		{name: "B4-tie-forward", nodes: tieNodes, arrivals: tieArrivals, horizon: 10},
		{name: "B4-tie-reversed", nodes: []Node{tieNodes[1], tieNodes[0]}, arrivals: tieArrivals, horizon: 10},
	}
}

type replayNodeInput struct {
	Name  string `json:"name"`
	Slots []int  `json:"slots"`
}

type replayInput struct {
	Events  [][]*int64        `json:"events"`
	Nodes   []replayNodeInput `json:"nodes"`
	Horizon *int64            `json:"horizon"`
}

func loadWorkload(path string) (workload, error) {
	file, err := os.Open(path)
	if err != nil {
		return workload{}, err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var input replayInput
	if err := decoder.Decode(&input); err != nil {
		return workload{}, fmt.Errorf("decode workload: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return workload{}, errors.New("input must contain one JSON object")
	}
	if input.Events == nil {
		return workload{}, errors.New("events must be an array")
	}
	w := workload{name: path, horizon: 30}
	if input.Horizon != nil {
		w.horizon = *input.Horizon
		if w.horizon <= 0 {
			return workload{}, errors.New("horizon must be positive")
		}
	}
	if input.Nodes == nil {
		w.nodes = defaultReplayNodes()
	} else {
		names := make(map[string]struct{}, len(input.Nodes))
		for _, node := range input.Nodes {
			if node.Name == "" {
				return workload{}, errors.New("node name must not be empty")
			}
			if _, exists := names[node.Name]; exists {
				return workload{}, fmt.Errorf("duplicate node name %q", node.Name)
			}
			names[node.Name] = struct{}{}
			slices.Sort(node.Slots)
			for i, slot := range node.Slots {
				if slot < 0 || (i > 0 && slot == node.Slots[i-1]) {
					return workload{}, fmt.Errorf("node %q has negative or repeated slot %d", node.Name, slot)
				}
			}
			w.nodes = append(w.nodes, Node{Name: node.Name, Free: node.Slots})
		}
	}
	largest := largestNode(w.nodes)
	if largest == 0 {
		return workload{}, errors.New("topology must have at least one GPU slot")
	}

	w.arrivals = make([]arrival, 0, len(input.Events))
	for i, event := range input.Events {
		if len(event) != 4 || event[0] == nil || event[1] == nil || event[2] == nil || event[3] == nil {
			return workload{}, fmt.Errorf("events[%d]: expected [arrivalSeconds, sequence, gpus, durationSeconds]", i)
		}
		at, sequence, gpus, duration := *event[0], *event[1], *event[2], *event[3]
		if at < 0 || sequence <= 0 || gpus <= 0 || gpus > int64(largest) || duration <= 0 {
			return workload{}, fmt.Errorf("events[%d]: arrival must be nonnegative, sequence and duration positive, and GPUs between 1 and %d", i, largest)
		}
		w.arrivals = append(w.arrivals, arrival{at, sequence, int(gpus), duration})
	}
	slices.SortFunc(w.arrivals, func(a, b arrival) int {
		if a.at != b.at {
			return cmp.Compare(a.at, b.at)
		}
		return cmp.Compare(a.sequence, b.sequence)
	})
	for i := 1; i < len(w.arrivals); i++ {
		a, b := w.arrivals[i-1], w.arrivals[i]
		if a.at == b.at && a.sequence == b.sequence {
			return workload{}, fmt.Errorf("duplicate sequence %d at time %d", a.sequence, a.at)
		}
	}
	return w, nil
}

// Replay runs policy comparisons without a database. Each line of output is a
// JSON object for one workload and policy, including the full observed timeline.
func Replay(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	selection := flags.String("workload", "all", "built-in workload: all, B1, B2, B3, or B4")
	input := flags.String("input", "", "path to a JSON workload instead of a built-in workload")
	policy := flags.String("policy", "all", "all, skip-best, skip-first, or strict-best")
	horizon := flags.Int64("horizon", 0, "positive observation-window length in seconds, overriding the workload default")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			if _, err := fmt.Fprintln(out, "Usage: platform replay [-workload B1|B2|B3|B4|all | -input FILE] [-policy POLICY] [-horizon SECONDS]"); err != nil {
				return err
			}
			flags.SetOutput(out)
			flags.PrintDefaults()
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	var givenHorizon, givenInput, givenWorkload bool
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "horizon":
			givenHorizon = true
		case "input":
			givenInput = true
		case "workload":
			givenWorkload = true
		}
	})
	if givenHorizon && *horizon <= 0 {
		return errors.New("-horizon must be positive")
	}
	if givenInput && givenWorkload {
		return errors.New("-input and -workload are mutually exclusive")
	}

	policies := []string{SkipBest, SkipFirst, StrictBest}
	if *policy != "all" {
		if !ValidPolicy(*policy) {
			return fmt.Errorf("unknown policy %q", *policy)
		}
		policies = []string{*policy}
	}
	var workloads []workload
	if givenInput {
		w, err := loadWorkload(*input)
		if err != nil {
			return err
		}
		workloads = []workload{w}
	} else {
		for _, w := range builtInWorkloads() {
			if *selection == "all" || w.name == *selection || (*selection == "B4" && (w.name == "B4-tie-forward" || w.name == "B4-tie-reversed")) {
				workloads = append(workloads, w)
			}
		}
		if len(workloads) == 0 {
			return fmt.Errorf("unknown workload %q", *selection)
		}
	}

	encoder := json.NewEncoder(out)
	for _, w := range workloads {
		if givenHorizon {
			w.horizon = *horizon
		}
		for _, policy := range policies {
			result, err := simulate(w, policy)
			if err != nil {
				return fmt.Errorf("%s, %s: %w", w.name, policy, err)
			}
			if err := encoder.Encode(result); err != nil {
				return err
			}
		}
	}
	return nil
}
