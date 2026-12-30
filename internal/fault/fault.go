// Package fault injects client-side network faults into HTTP requests. The store's
// servers are out of reach, so like a Jepsen nemesis on a hosted service, the faults
// sit between the client and the network: delays, lost responses, and duplicated requests.
package fault

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// ErrInjected marks a failure the transport made up. The request may have reached the store.
var ErrInjected = errors.New("injected fault")

// Config sets how often each fault fires, as a probability per request.
type Config struct {
	Delay     float64       // sleep before sending
	MaxDelay  time.Duration // upper bound of that sleep
	Lose      float64       // send the request, then discard the response and report an error
	Duplicate float64       // send the request twice, then report an error
	Seed      uint64
}

// Transport wraps another RoundTripper with faults.
type Transport struct {
	next http.RoundTripper
	cfg  Config
	mu   sync.Mutex
	rng  *rand.Rand

	delayed, lost, duplicated, undupable atomic.Int64
}

// Counts is how many times each fault fired.
type Counts struct {
	Delayed    int64 `json:"delayed"`
	Lost       int64 `json:"lost"`
	Duplicated int64 `json:"duplicated"`
	Undupable  int64 `json:"undupable"` // duplicate rolled but the request body could not be buffered
}

// Counts reports the faults fired so far.
func (t *Transport) Counts() Counts {
	return Counts{Delayed: t.delayed.Load(), Lost: t.lost.Load(), Duplicated: t.duplicated.Load(), Undupable: t.undupable.Load()}
}

var _ http.RoundTripper = (*Transport)(nil)

// New wraps next.
func New(next http.RoundTripper, cfg Config) *Transport {
	return &Transport{next: next, cfg: cfg, rng: rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))}
}

func (t *Transport) roll() (delay time.Duration, lose, dup bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cfg.MaxDelay > 0 && t.rng.Float64() < t.cfg.Delay {
		delay = time.Duration(t.rng.Int64N(int64(t.cfg.MaxDelay)))
	}
	lose = t.rng.Float64() < t.cfg.Lose
	dup = t.rng.Float64() < t.cfg.Duplicate
	return delay, lose, dup
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	delay, lose, dup := t.roll()
	if delay > 0 {
		t.delayed.Add(1)
		if err := sleep(req.Context(), delay); err != nil {
			return nil, err
		}
	}
	if dup {
		if err := replayable(req); err != nil {
			t.undupable.Add(1)
			return nil, errors.Join(ErrInjected, err)
		}
		t.duplicated.Add(1)
		return t.duplicate(req)
	}
	resp, err := t.next.RoundTrip(req)
	if err != nil || !lose {
		return resp, err
	}
	t.lost.Add(1)
	drain(resp)
	return nil, errors.Join(ErrInjected, errors.New("response lost after the request was sent"))
}

// duplicate sends the same signed request twice, the way a client retrying after a
// timeout would, and reports neither answer: the store must apply at most one.
func (t *Transport) duplicate(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	drain(resp)
	again := req.Clone(req.Context())
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			return nil, errors.Join(ErrInjected, err)
		}
		again.Body = body
	}
	resp, err = t.next.RoundTrip(again)
	if err != nil {
		return nil, errors.Join(ErrInjected, err)
	}
	drain(resp)
	return nil, errors.Join(ErrInjected, errors.New("request sent twice, answers discarded"))
}

// replayable buffers a request body that cannot be read twice. Test bodies are small.
func replayable(req *http.Request) error {
	if req.GetBody != nil || req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	b, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return fmt.Errorf("buffering request body to send it twice: %w", err)
	}
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }
	req.Body, _ = req.GetBody()
	return nil
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
