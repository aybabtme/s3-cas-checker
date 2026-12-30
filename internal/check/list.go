package check

import "slices"

// ListAttempts is what the append workload's clients know about their own appends.
// Each attempt appends one ID nobody else uses.
type ListAttempts struct {
	Acked   []string // the store returned 200
	Refused []string // the store returned 412
	Unknown []string // timeout, lost response, 5xx: may or may not be in the list
}

// ListResult compares the final list with what clients were told.
type ListResult struct {
	Final      int      `json:"final_len"`
	Acked      int      `json:"acked"`
	Refused    int      `json:"refused"`
	Unknown    int      `json:"unknown"`
	Lost       []string `json:"lost,omitempty"`       // acked, missing from the final list
	Phantom    []string `json:"phantom,omitempty"`    // refused with 412, present anyway
	Duplicated []string `json:"duplicated,omitempty"` // present more than once
	Unexpected []string `json:"unexpected,omitempty"` // present, never attempted
}

// OK reports whether the list is consistent with every answer the store gave.
func (r ListResult) OK() bool {
	return len(r.Lost) == 0 && len(r.Phantom) == 0 && len(r.Duplicated) == 0 && len(r.Unexpected) == 0
}

// List checks the final list read after the run against the attempts.
func List(final []string, a ListAttempts) ListResult {
	seen := map[string]int{}
	for _, id := range final {
		seen[id]++
	}
	attempted := map[string]struct{}{}
	for _, ids := range [][]string{a.Acked, a.Refused, a.Unknown} {
		for _, id := range ids {
			attempted[id] = struct{}{}
		}
	}
	r := ListResult{Final: len(final), Acked: len(a.Acked), Refused: len(a.Refused), Unknown: len(a.Unknown)}
	for _, id := range a.Acked {
		if seen[id] == 0 {
			r.Lost = append(r.Lost, id)
		}
	}
	for _, id := range a.Refused {
		if seen[id] > 0 {
			r.Phantom = append(r.Phantom, id)
		}
	}
	for id, n := range seen {
		if n > 1 {
			r.Duplicated = append(r.Duplicated, id)
		}
		if _, ok := attempted[id]; !ok {
			r.Unexpected = append(r.Unexpected, id)
		}
	}
	slices.Sort(r.Duplicated)
	slices.Sort(r.Unexpected)
	return r
}
