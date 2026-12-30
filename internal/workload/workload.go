// Package workload drives concurrent clients against one object and records what happened.
package workload

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/aybabtme/s3-cas-checker/internal/check"
	"github.com/aybabtme/s3-cas-checker/internal/history"
	"github.com/aybabtme/s3-cas-checker/internal/store"
)

// Params shape a run.
type Params struct {
	Clients   int
	Duration  time.Duration
	OpTimeout time.Duration
	Seed      uint64
	RunID     string // makes every value in the run unique across runs on the same key
}

// Register runs the register workload: each client reads, then CASes from what it read,
// and now and then tries a create that must be refused. Setup writes the initial value
// unconditionally through setup, which carries no faults.
func Register(ctx context.Context, setup, s *store.Store, p Params) (initial string, ops []history.Op, err error) {
	initial = p.RunID + "/init"
	if r := setup.PutUnconditional(ctx, []byte(initial)); r.Class != store.Acked {
		return "", nil, fmt.Errorf("writing initial value %q: status %d: %w", initial, r.Status, r.Err)
	}
	rec := history.NewRecorder()
	runCtx, cancel := context.WithTimeout(ctx, p.Duration)
	defer cancel()
	var wg sync.WaitGroup
	for c := range p.Clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			registerClient(runCtx, s, rec, p, c)
		}()
	}
	wg.Wait()
	return initial, rec.Ops(), nil
}

func registerClient(ctx context.Context, s *store.Store, rec *history.Recorder, p Params, c int) {
	rng := rand.New(rand.NewPCG(p.Seed, uint64(c)))
	var lastValue, lastETag string
	for n := 0; ctx.Err() == nil; n++ {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.OpTimeout)
		roll := rng.Float64()
		switch {
		case lastETag == "" || roll < 0.3:
			call := rec.Now()
			body, etag, found, r := s.Get(opCtx)
			op := history.Op{Client: c, Kind: history.Read, Outcome: outcome(r), Status: r.Status, Error: errText(r), CallNs: call, RetNs: rec.Now()}
			if r.Class == store.Acked && found {
				op.Value = string(body)
				lastValue, lastETag = op.Value, etag
			}
			rec.Add(op)
		case roll < 0.9:
			next := fmt.Sprintf("%s/c%d/%d", p.RunID, c, n)
			call := rec.Now()
			r := s.PutIfMatch(opCtx, []byte(next), lastETag)
			rec.Add(history.Op{Client: c, Kind: history.CAS, Expect: lastValue, Value: next, Outcome: outcome(r), Status: r.Status, Error: errText(r), CallNs: call, RetNs: rec.Now()})
			lastETag = "" // read again before the next CAS
		default:
			next := fmt.Sprintf("%s/c%d/%d/create", p.RunID, c, n)
			call := rec.Now()
			r := s.PutIfAbsent(opCtx, []byte(next))
			rec.Add(history.Op{Client: c, Kind: history.Create, Value: next, Outcome: outcome(r), Status: r.Status, Error: errText(r), CallNs: call, RetNs: rec.Now()})
		}
		cancel()
	}
}

// list is the append workload's object body.
type list struct {
	IDs []string `json:"ids"`
}

// Append runs the append workload: each client reads the list, appends one fresh ID and
// writes it back with If-Match, retrying from a fresh read on 412. After the run, setup
// reads the final list without faults.
func Append(ctx context.Context, setup, s *store.Store, p Params) (final []string, attempts check.ListAttempts, err error) {
	empty, err := json.Marshal(list{IDs: []string{}})
	if err != nil {
		return nil, attempts, fmt.Errorf("encoding empty list: %w", err)
	}
	if r := setup.PutUnconditional(ctx, empty); r.Class != store.Acked {
		return nil, attempts, fmt.Errorf("writing empty list: status %d: %w", r.Status, r.Err)
	}
	runCtx, cancel := context.WithTimeout(ctx, p.Duration)
	defer cancel()
	var (
		wg sync.WaitGroup
		mu sync.Mutex
	)
	for c := range p.Clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mine := appendClient(runCtx, s, p, c)
			mu.Lock()
			attempts.Acked = append(attempts.Acked, mine.Acked...)
			attempts.Refused = append(attempts.Refused, mine.Refused...)
			attempts.Unknown = append(attempts.Unknown, mine.Unknown...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	body, _, found, r := setup.Get(ctx)
	if r.Class != store.Acked || !found {
		return nil, attempts, fmt.Errorf("reading final list: found %t, status %d: %w", found, r.Status, r.Err)
	}
	var l list
	if err := json.Unmarshal(body, &l); err != nil {
		return nil, attempts, fmt.Errorf("decoding final list %q: %w", body, err)
	}
	return l.IDs, attempts, nil
}

func appendClient(ctx context.Context, s *store.Store, p Params, c int) check.ListAttempts {
	var mine check.ListAttempts
	for n := 0; ctx.Err() == nil; n++ {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.OpTimeout)
		body, etag, found, r := s.Get(opCtx)
		var l list
		if r.Class != store.Acked || !found || json.Unmarshal(body, &l) != nil {
			cancel()
			continue // reads change nothing; try again
		}
		id := fmt.Sprintf("%s/c%d/%d", p.RunID, c, n)
		next, err := json.Marshal(list{IDs: append(l.IDs, id)})
		if err != nil {
			cancel()
			continue
		}
		w := s.PutIfMatch(opCtx, next, etag)
		cancel()
		switch w.Class {
		case store.Acked:
			mine.Acked = append(mine.Acked, id)
		case store.Refused:
			mine.Refused = append(mine.Refused, id)
		default:
			mine.Unknown = append(mine.Unknown, id)
		}
	}
	return mine
}

func outcome(r store.Result) history.Outcome {
	switch r.Class {
	case store.Acked:
		return history.OK
	case store.Refused:
		return history.Fail
	default:
		return history.Info
	}
}

func errText(r store.Result) string {
	if r.Err == nil {
		return ""
	}
	return r.Err.Error()
}
