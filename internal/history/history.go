// Package history records what every client asked a store to do and what came back,
// with invocation and completion times on one monotonic clock, the way Jepsen does.
package history

import (
	"math"
	"sync"
	"time"
)

// Outcome is what a client knows about an operation once it returns.
type Outcome string

const (
	// OK means the store acknowledged the operation.
	OK Outcome = "ok"
	// Fail means the store definitely did not apply the operation (a 412).
	Fail Outcome = "fail"
	// Info means the outcome is unknown: a timeout, a lost response, a 5xx.
	// The operation may or may not have taken effect, at any time after it was invoked.
	Info Outcome = "info"
)

// Kind names an operation.
type Kind string

const (
	Read   Kind = "read"
	CAS    Kind = "cas"
	Create Kind = "create"
)

// Op is one completed operation.
type Op struct {
	Client  int     `json:"client"`
	Kind    Kind    `json:"kind"`
	Expect  string  `json:"expect,omitempty"` // CAS: the value whose ETag went in If-Match
	Value   string  `json:"value,omitempty"`  // Read: value seen; CAS/Create: value written
	Outcome Outcome `json:"outcome"`
	Status  int     `json:"status,omitempty"` // HTTP status when one came back
	Error   string  `json:"error,omitempty"`
	CallNs  int64   `json:"call_ns"`
	RetNs   int64   `json:"return_ns"` // math.MaxInt64 for Info: it may linearize any time after the call
}

// Recorder collects operations from many goroutines.
type Recorder struct {
	start time.Time
	mu    sync.Mutex
	ops   []Op
}

// NewRecorder starts the clock.
func NewRecorder() *Recorder {
	return &Recorder{start: time.Now()}
}

// Now is the recorder's monotonic clock, in nanoseconds since it started.
func (r *Recorder) Now() int64 {
	return int64(time.Since(r.start))
}

// Add records a finished operation. Info operations get an open-ended return time.
func (r *Recorder) Add(op Op) {
	if op.Outcome == Info {
		op.RetNs = math.MaxInt64
	}
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

// Ops returns a copy of everything recorded so far.
func (r *Recorder) Ops() []Op {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Op(nil), r.ops...)
}
