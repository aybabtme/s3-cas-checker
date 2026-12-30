// Command s3-cas-checker tests whether an S3-compatible store really enforces
// conditional writes (If-Match, If-None-Match), Jepsen-style: concurrent clients,
// client-side faults, a recorded history, and a linearizability check.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/aybabtme/s3-cas-checker/internal/check"
	"github.com/aybabtme/s3-cas-checker/internal/fault"
	"github.com/aybabtme/s3-cas-checker/internal/history"
	"github.com/aybabtme/s3-cas-checker/internal/store"
	"github.com/aybabtme/s3-cas-checker/internal/workload"
)

const usageFooter = `
Exit status: 0 when every check passes, 1 when the store broke a rule, 2 on usage or setup errors.
Report bugs: https://github.com/aybabtme/s3-cas-checker/issues
`

// errAnomaly means the run worked and the store failed a check.
var errAnomaly = errors.New("the store violated conditional-write semantics")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, errAnomaly):
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	case errors.Is(err, flag.ErrHelp):
		os.Exit(0)
	default:
		fmt.Fprintln(os.Stderr, "s3-cas-checker:", err)
		os.Exit(2)
	}
}

type options struct {
	endpoint, region, bucket, prefix string
	accessKey, secretKey             string
	pathStyle                        bool
	workloads                        string
	clients                          int
	duration, opTimeout, checkTime   time.Duration
	etagForm                         string
	faults                           string
	sabotage                         string
	seed                             uint64
	out                              string
	recheck                          string
}

func parse(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("s3-cas-checker", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.endpoint, "endpoint", "", "S3 endpoint URL, e.g. https://nyc3.digitaloceanspaces.com (required)")
	fs.StringVar(&o.region, "region", "us-east-1", "signing region")
	fs.StringVar(&o.bucket, "bucket", "", "bucket to write test objects in; use a throwaway bucket (required)")
	fs.StringVar(&o.prefix, "prefix", "s3-cas-checker", "key prefix; each run writes under <prefix>/<run id>/")
	fs.StringVar(&o.accessKey, "access-key", "", "access key (default $AWS_ACCESS_KEY_ID)")
	fs.StringVar(&o.secretKey, "secret-key", "", "secret key (default $AWS_SECRET_ACCESS_KEY; prefer it, flags show in ps)")
	fs.BoolVar(&o.pathStyle, "path-style", false, "address the bucket in the path instead of the host name (MinIO)")
	fs.StringVar(&o.workloads, "workloads", "basic,register,append", "comma-separated: basic, register, append")
	fs.IntVar(&o.clients, "clients", 20, "concurrent clients per workload")
	fs.DurationVar(&o.duration, "duration", 30*time.Second, "how long each concurrent workload runs")
	fs.DurationVar(&o.opTimeout, "op-timeout", 5*time.Second, "per-request deadline; a request past it has an unknown outcome")
	fs.DurationVar(&o.checkTime, "check-timeout", 2*time.Minute, "how long the linearizability search may run")
	fs.StringVar(&o.etagForm, "etag", "quoted", "how If-Match carries the ETag in concurrent workloads: quoted or unquoted")
	fs.StringVar(&o.faults, "faults", "none", "client-side faults: none, or net (delays, lost responses, duplicated requests)")
	fs.StringVar(&o.sabotage, "sabotage", "none", "break the client on purpose to prove the checks catch it: none or drop-conditions")
	fs.Uint64Var(&o.seed, "seed", uint64(time.Now().UnixNano()), "seed for client choices and faults")
	fs.StringVar(&o.out, "out", "", "directory for report.json, histories and the register timeline (default: a new temp dir)")
	fs.StringVar(&o.recheck, "recheck", "", "re-run the register checks on a finished run's -out directory instead of testing a store (use a larger -check-timeout)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: s3-cas-checker -endpoint URL -bucket NAME [flags]")
		fs.PrintDefaults()
		fmt.Fprint(stderr, usageFooter)
	}
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if o.recheck != "" {
		return o, nil
	}
	// read after parsing so -help never prints a secret as a default
	if o.accessKey == "" {
		o.accessKey = os.Getenv("AWS_ACCESS_KEY_ID")
	}
	if o.secretKey == "" {
		o.secretKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	var missing []string
	for name, v := range map[string]string{"-endpoint": o.endpoint, "-bucket": o.bucket, "-access-key": o.accessKey, "-secret-key": o.secretKey} {
		if v == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return o, fmt.Errorf("missing required %s", strings.Join(missing, ", "))
	}
	if o.etagForm != string(store.Quoted) && o.etagForm != string(store.Unquoted) {
		return o, fmt.Errorf("-etag %q: want quoted or unquoted", o.etagForm)
	}
	if o.faults != "none" && o.faults != "net" {
		return o, fmt.Errorf("-faults %q: want none or net", o.faults)
	}
	if o.sabotage != string(store.NoSabotage) && o.sabotage != string(store.DropConditions) {
		return o, fmt.Errorf("-sabotage %q: want none or drop-conditions", o.sabotage)
	}
	for _, w := range strings.Split(o.workloads, ",") {
		if w != "basic" && w != "register" && w != "append" {
			return o, fmt.Errorf("-workloads: unknown workload %q", w)
		}
	}
	return o, nil
}

// Report is everything a run found, written to report.json.
type Report struct {
	RunID    string                  `json:"run_id"`
	Endpoint string                  `json:"endpoint"`
	Bucket   string                  `json:"bucket"`
	Options  map[string]string       `json:"options"`
	Basic    []workload.Probe        `json:"basic,omitempty"`
	Register *RegisterReport         `json:"register,omitempty"`
	Append   *check.ListResult       `json:"append,omitempty"`
	Faults   map[string]fault.Counts `json:"faults,omitempty"`
	Pass     bool                    `json:"pass"`
}

// RegisterReport sums up the register workload.
type RegisterReport struct {
	Ops          int                `json:"ops"`
	ByOutcome    map[string]int     `json:"by_outcome"`
	Linearizable check.Linearizable `json:"linearizable"`
	Direct       check.Anomalies    `json:"direct"`
	Timeline     string             `json:"timeline,omitempty"`
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, err := parse(args, stderr)
	if err != nil {
		return err
	}
	if o.recheck != "" {
		return recheck(o, stdout)
	}
	runID := newRunID()
	if o.out == "" {
		if o.out, err = os.MkdirTemp("", "s3-cas-checker-"+runID+"-"); err != nil {
			return fmt.Errorf("creating output directory: %w", err)
		}
	} else if err := os.MkdirAll(o.out, 0o755); err != nil {
		return fmt.Errorf("creating output directory %q: %w", o.out, err)
	}
	base := o.prefix + "/" + runID + "/"
	plain := &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	open := func(key string, form store.ETagForm, hc *http.Client, sab store.Sabotage) *store.Store {
		return store.New(store.Config{
			Endpoint: o.endpoint, Region: o.region, Bucket: o.bucket, Key: base + key,
			AccessKey: o.accessKey, SecretKey: o.secretKey, PathStyle: o.pathStyle,
			ETagForm: form, Sabotage: sab, HTTP: hc,
		})
	}
	faultCfg := fault.Config{} // -faults none: every probability is zero, so the transport passes requests through
	if o.faults == "net" {
		faultCfg = fault.Config{Delay: 0.2, MaxDelay: 300 * time.Millisecond, Lose: 0.05, Duplicate: 0.05}
	}
	faulty := func(salt uint64) (*http.Client, *fault.Transport) {
		cfg := faultCfg
		cfg.Seed = o.seed ^ salt
		t := fault.New(http.DefaultTransport.(*http.Transport).Clone(), cfg)
		return &http.Client{Transport: t}, t
	}
	p := workload.Params{Clients: o.clients, Duration: o.duration, OpTimeout: o.opTimeout, Seed: o.seed, RunID: runID}
	rep := Report{RunID: runID, Endpoint: o.endpoint, Bucket: o.bucket, Pass: true, Options: map[string]string{
		"workloads": o.workloads, "clients": fmt.Sprint(o.clients), "duration": o.duration.String(),
		"etag": o.etagForm, "faults": o.faults, "sabotage": o.sabotage, "seed": fmt.Sprint(o.seed), "prefix": base,
	}}
	form, sab := store.ETagForm(o.etagForm), store.Sabotage(o.sabotage)
	fmt.Fprintf(stdout, "run %s on %s/%s, output in %s\n", runID, o.endpoint, o.bucket, o.out)

	for _, w := range strings.Split(o.workloads, ",") {
		switch w {
		case "basic":
			rep.Basic = workload.Basic(ctx, func(key string, f store.ETagForm) *store.Store { return open(key, f, plain, sab) }, "basic", runID)
			for _, pr := range rep.Basic {
				mark := "pass"
				if !pr.Pass() {
					mark, rep.Pass = "FAIL", false
				}
				fmt.Fprintf(stdout, "basic  %s  %s (want %d, got %d)\n", mark, pr.Name, pr.WantStatus, pr.GotStatus)
			}
		case "register":
			hc, ft := faulty(1)
			initial, ops, err := workload.Register(ctx, open("register", form, plain, store.NoSabotage), open("register", form, hc, sab), p)
			if err != nil {
				return fmt.Errorf("running register workload: %w", err)
			}
			rr, err := checkRegister(o, initial, ops)
			if err != nil {
				return err
			}
			rep.Register = rr
			rep.addFaults("register", ft)
			if rr.Linearizable == check.No || !rr.Direct.Empty() {
				rep.Pass = false
			}
			fmt.Fprintf(stdout, "register  %d ops %v  linearizable=%s  double-cas=%d double-create=%d\n",
				rr.Ops, rr.ByOutcome, rr.Linearizable, len(rr.Direct.DoubleCAS), rr.Direct.DoubleCreate)
		case "append":
			hc, ft := faulty(2)
			final, attempts, err := workload.Append(ctx, open("append", form, plain, store.NoSabotage), open("append", form, hc, sab), p)
			if err != nil {
				return fmt.Errorf("running append workload: %w", err)
			}
			res := check.List(final, attempts)
			rep.Append = &res
			rep.addFaults("append", ft)
			if !res.OK() {
				rep.Pass = false
			}
			fmt.Fprintf(stdout, "append  final=%d acked=%d refused=%d unknown=%d  lost=%d phantom=%d duplicated=%d unexpected=%d\n",
				res.Final, res.Acked, res.Refused, res.Unknown, len(res.Lost), len(res.Phantom), len(res.Duplicated), len(res.Unexpected))
		}
		if err := writeJSON(filepath.Join(o.out, "report.json"), rep); err != nil {
			return err
		}
	}
	if !rep.Pass {
		return fmt.Errorf("run %s: %w; details in %s", runID, errAnomaly, filepath.Join(o.out, "report.json"))
	}
	fmt.Fprintln(stdout, "PASS")
	return nil
}

func (r *Report) addFaults(name string, t *fault.Transport) {
	if r.Faults == nil {
		r.Faults = map[string]fault.Counts{}
	}
	r.Faults[name] = t.Counts()
}

func checkRegister(o options, initial string, ops []history.Op) (*RegisterReport, error) {
	if err := writeJSON(filepath.Join(o.out, "register-history.json"), ops); err != nil {
		return nil, err
	}
	rr := &RegisterReport{Ops: len(ops), ByOutcome: map[string]int{}}
	for _, op := range ops {
		rr.ByOutcome[string(op.Kind)+":"+string(op.Outcome)]++
	}
	rr.Direct = check.Direct(initial, ops)
	verdict, info := check.Register(initial, ops, o.checkTime)
	rr.Linearizable = verdict
	if verdict != check.Yes {
		rr.Timeline = filepath.Join(o.out, "register-timeline.html")
		if err := porcupine.VisualizePath(check.RegisterModel(initial), info, rr.Timeline); err != nil {
			return nil, fmt.Errorf("writing register timeline: %w", err)
		}
	}
	return rr, nil
}

// recheck loads a run's register history and checks it again, writing recheck.json.
func recheck(o options, stdout io.Writer) error {
	var rep Report
	if err := readJSON(filepath.Join(o.recheck, "report.json"), &rep); err != nil {
		return err
	}
	var ops []history.Op
	if err := readJSON(filepath.Join(o.recheck, "register-history.json"), &ops); err != nil {
		return err
	}
	o.out = o.recheck
	rr, err := checkRegister(o, rep.RunID+"/init", ops)
	if err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(o.recheck, "recheck.json"), rr); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "recheck %s  %d ops  linearizable=%s  double-cas=%d double-create=%d\n",
		o.recheck, rr.Ops, rr.Linearizable, len(rr.Direct.DoubleCAS), rr.Direct.DoubleCreate)
	if rr.Linearizable == check.No || !rr.Direct.Empty() {
		return fmt.Errorf("recheck %s: %w", o.recheck, errAnomaly)
	}
	return nil
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading %q: %w", path, err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("decoding %q: %w", path, err)
	}
	return nil
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding %s: %w", filepath.Base(path), err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		return fmt.Errorf("writing %q: %w", path, err)
	}
	return nil
}

func newRunID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b) // crypto/rand.Read never fails on supported platforms
	return time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b)
}
