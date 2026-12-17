package main

import (
	"testing"
	"time"
)

func TestWorkerTerminationAtDeadline(t *testing.T) {
	deadline := time.Date(2026, time.January, 1, 12, 0, 30, 0, time.UTC)
	before, after := deadline.Add(-time.Microsecond), deadline.Add(time.Microsecond)
	for _, tt := range []struct {
		name, requested, status string
		now, finished           time.Time
		deadline                *time.Time
	}{
		{"cancel before deadline", "CANCELED", "CANCELED", before, before, &deadline},
		{"cancel at deadline", "CANCELED", "COMPLETED", deadline, deadline, &deadline},
		{"cancel after deadline", "CANCELED", "COMPLETED", after, deadline, &deadline},
		{"complete before deadline", "COMPLETED", "COMPLETED", before, before, &deadline},
		{"complete after deadline", "COMPLETED", "COMPLETED", after, deadline, &deadline},
		{"cancel without deadline", "CANCELED", "CANCELED", after, after, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			status, finished := workerTermination(tt.now, tt.deadline, tt.requested)
			if status != tt.status || !finished.Equal(tt.finished) {
				t.Fatalf("got (%s, %s), want (%s, %s)", status, finished, tt.status, tt.finished)
			}
		})
	}
}
