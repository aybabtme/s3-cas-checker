package check

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/aybabtme/s3-cas-checker/internal/history"
)

// op builds a history entry; info ops get an open return time like the recorder gives them.
func op(client int, kind history.Kind, expect, value string, out history.Outcome, call, ret int64) history.Op {
	if out == history.Info {
		ret = math.MaxInt64
	}
	return history.Op{Client: client, Kind: kind, Expect: expect, Value: value, Outcome: out, CallNs: call, RetNs: ret}
}

func TestRegister(t *testing.T) {
	const init = "init"
	cases := []struct {
		name string
		ops  []history.Op
		want Linearizable
	}{
		{
			name: "sequential cas chain",
			ops: []history.Op{
				op(0, history.Read, "", init, history.OK, 10, 20),
				op(0, history.CAS, init, "a", history.OK, 30, 40),
				op(1, history.Read, "", "a", history.OK, 50, 60),
				op(1, history.CAS, "a", "b", history.OK, 70, 80),
			},
			want: Yes,
		},
		{
			name: "two concurrent cas from one etag, one refused",
			ops: []history.Op{
				op(0, history.CAS, init, "a", history.OK, 10, 50),
				op(1, history.CAS, init, "b", history.Fail, 20, 60),
				op(2, history.Read, "", "a", history.OK, 70, 80),
			},
			want: Yes,
		},
		{
			name: "two concurrent cas from one etag, both acknowledged",
			ops: []history.Op{
				op(0, history.CAS, init, "a", history.OK, 10, 50),
				op(1, history.CAS, init, "b", history.OK, 20, 60),
			},
			want: No,
		},
		{
			name: "412 while the expected value was current",
			ops: []history.Op{
				op(0, history.CAS, init, "a", history.Fail, 10, 20),
				op(1, history.Read, "", init, history.OK, 30, 40),
			},
			want: No,
		},
		{
			name: "stale read after an acknowledged write",
			ops: []history.Op{
				op(0, history.CAS, init, "a", history.OK, 10, 20),
				op(1, history.Read, "", init, history.OK, 30, 40),
			},
			want: No,
		},
		{
			name: "unknown cas that took effect later",
			ops: []history.Op{
				op(0, history.CAS, init, "a", history.Info, 10, 0),
				op(1, history.Read, "", init, history.OK, 30, 40),
				op(1, history.Read, "", "a", history.OK, 50, 60),
			},
			want: Yes,
		},
		{
			name: "unknown cas that never took effect",
			ops: []history.Op{
				op(0, history.CAS, init, "a", history.Info, 10, 0),
				op(1, history.Read, "", init, history.OK, 30, 40),
			},
			want: Yes,
		},
		{
			name: "read of a value nobody wrote",
			ops: []history.Op{
				op(0, history.Read, "", "ghost", history.OK, 10, 20),
			},
			want: No,
		},
		{
			name: "create over an existing object refused",
			ops: []history.Op{
				op(0, history.Create, "", "c", history.Fail, 10, 20),
				op(0, history.Read, "", init, history.OK, 30, 40),
			},
			want: Yes,
		},
		{
			name: "create over an existing object acknowledged",
			ops: []history.Op{
				op(0, history.Create, "", "c", history.OK, 10, 20),
			},
			want: No,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := Register(init, tc.ops, 10*time.Second)
			if got != tc.want {
				t.Fatalf("Register() = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestDirect(t *testing.T) {
	ops := []history.Op{
		op(0, history.CAS, "init", "a", history.OK, 10, 50),
		op(1, history.CAS, "init", "b", history.OK, 20, 60),
		op(2, history.CAS, "a", "c", history.OK, 70, 80),
		op(3, history.CAS, "a", "d", history.Fail, 70, 80),
		op(4, history.CAS, "c", "e", history.Info, 90, 0),
		op(5, history.Create, "", "f", history.OK, 90, 95),
	}
	want := Anomalies{DoubleCAS: map[string]int{"init": 2}, DoubleCreate: 1}
	if got := Direct("init", ops); !reflect.DeepEqual(got, want) {
		t.Fatalf("Direct() = %+v, want %+v", got, want)
	}
}

func TestList(t *testing.T) {
	cases := []struct {
		name  string
		final []string
		a     ListAttempts
		want  ListResult
	}{
		{
			name:  "consistent",
			final: []string{"a", "b", "u1"},
			a:     ListAttempts{Acked: []string{"a", "b"}, Refused: []string{"r"}, Unknown: []string{"u1", "u2"}},
			want:  ListResult{Final: 3, Acked: 2, Refused: 1, Unknown: 2},
		},
		{
			name:  "every kind of anomaly",
			final: []string{"a", "r", "x", "x"},
			a:     ListAttempts{Acked: []string{"a", "b"}, Refused: []string{"r"}},
			want: ListResult{Final: 4, Acked: 2, Refused: 1,
				Lost: []string{"b"}, Phantom: []string{"r"}, Duplicated: []string{"x"}, Unexpected: []string{"x"}},
		},
		{
			name: "empty run",
			want: ListResult{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := List(tc.final, tc.a)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("List() = %+v, want %+v", got, tc.want)
			}
			if got.OK() != tc.want.OK() {
				t.Fatalf("OK() = %t, want %t", got.OK(), tc.want.OK())
			}
		})
	}
}
