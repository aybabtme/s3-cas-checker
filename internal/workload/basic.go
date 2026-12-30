package workload

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/aybabtme/s3-cas-checker/internal/store"
)

// Probe is one single-client check of a conditional-write rule.
type Probe struct {
	Name       string `json:"name"`
	WantStatus int    `json:"want_status"`
	AltStatus  int    `json:"alt_status,omitempty"` // another status that means the same thing
	GotStatus  int    `json:"got_status"`
	WantBody   string `json:"want_body"`
	GotBody    string `json:"got_body"`
	Error      string `json:"error,omitempty"`
}

// Pass reports whether the store answered and stored what the rule requires.
func (p Probe) Pass() bool {
	statusOK := p.GotStatus == p.WantStatus || (p.AltStatus != 0 && p.GotStatus == p.AltStatus)
	return statusOK && p.WantBody == p.GotBody && p.Error == ""
}

// rule is one probe: arrange the key, then make the conditional write under test.
type rule struct {
	name       string
	form       store.ETagForm
	wantStatus int
	altStatus  int
	// write gets the store, the ETag of the current body ("" if absent) and of an earlier,
	// replaced body ("" if none), and makes the write under test.
	write func(ctx context.Context, s *store.Store, current, stale string, body []byte) store.Result
	// state is what the key holds before the write: "absent", "one" (one body), "two" (replaced once)
	state string
}

// Basic checks each conditional-write rule once, from one client, without faults. Every
// rule gets its own key and sets it up itself, so one wrong answer cannot change the
// starting point of the next rule. open returns a Store for a key with an ETag form.
func Basic(ctx context.Context, open func(key string, form store.ETagForm) *store.Store, prefix, runID string) []Probe {
	ifMatch := func(etag func(cur, stale string) string) func(context.Context, *store.Store, string, string, []byte) store.Result {
		return func(ctx context.Context, s *store.Store, cur, stale string, body []byte) store.Result {
			return s.PutIfMatch(ctx, body, etag(cur, stale))
		}
	}
	current := func(cur, _ string) string { return cur }
	staleTag := func(_, stale string) string { return stale }
	never := func(_, _ string) string { return `"` + strings.Repeat("0", 32) + `"` }
	ifAbsent := func(ctx context.Context, s *store.Store, _, _ string, body []byte) store.Result {
		return s.PutIfAbsent(ctx, body)
	}
	rules := []rule{
		{name: "If-Match with the current ETag, quoted, is applied", form: store.Quoted, state: "one", wantStatus: http.StatusOK, write: ifMatch(current)},
		{name: "If-Match with the current ETag, unquoted, is applied", form: store.Unquoted, state: "one", wantStatus: http.StatusOK, write: ifMatch(current)},
		{name: "If-Match with a stale ETag, quoted, is refused", form: store.Quoted, state: "two", wantStatus: http.StatusPreconditionFailed, write: ifMatch(staleTag)},
		{name: "If-Match with a stale ETag, unquoted, is refused", form: store.Unquoted, state: "two", wantStatus: http.StatusPreconditionFailed, write: ifMatch(staleTag)},
		{name: "If-Match with an ETag never issued is refused", form: store.Quoted, state: "one", wantStatus: http.StatusPreconditionFailed, write: ifMatch(never)},
		{name: "If-Match on a missing object is refused", form: store.Quoted, state: "absent", wantStatus: http.StatusPreconditionFailed, altStatus: http.StatusNotFound, write: ifMatch(never)},
		{name: "If-None-Match: * on an existing object is refused", form: store.Quoted, state: "one", wantStatus: http.StatusPreconditionFailed, write: ifAbsent},
		{name: "If-None-Match: * on a missing object is applied", form: store.Quoted, state: "absent", wantStatus: http.StatusOK, write: ifAbsent},
	}
	probes := make([]Probe, 0, len(rules))
	for i, r := range rules {
		probes = append(probes, runRule(ctx, open(fmt.Sprintf("%s/%d", prefix, i), r.form), r, runID+"/"+fmt.Sprint(i)))
	}
	return probes
}

func runRule(ctx context.Context, s *store.Store, r rule, tag string) Probe {
	p := Probe{Name: r.name, WantStatus: r.wantStatus, AltStatus: r.altStatus}
	var cur, stale, before string
	if r.state != "absent" {
		before = tag + "/first"
		if res := s.PutUnconditional(ctx, []byte(before)); res.Class != store.Acked {
			p.Error = fmt.Sprintf("setting up: status %d: %s", res.Status, errText(res))
			return p
		}
		_, cur, _, _ = s.Get(ctx)
	}
	if r.state == "two" {
		stale = cur
		before = tag + "/second"
		if res := s.PutUnconditional(ctx, []byte(before)); res.Class != store.Acked {
			p.Error = fmt.Sprintf("setting up: status %d: %s", res.Status, errText(res))
			return p
		}
		_, cur, _, _ = s.Get(ctx)
	}
	attempt := tag + "/attempt"
	res := r.write(ctx, s, cur, stale, []byte(attempt))
	p.GotStatus = res.Status
	if res.Class == store.Unknown && (r.altStatus == 0 || res.Status != r.altStatus) {
		p.Error = errText(res)
	}
	p.WantBody = before
	if r.wantStatus == http.StatusOK {
		p.WantBody = attempt
	}
	body, _, _, _ := s.Get(ctx)
	p.GotBody = string(body)
	return p
}
