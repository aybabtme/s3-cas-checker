// Package check decides whether a recorded history is one a correct
// compare-and-swap register could have produced.
package check

import (
	"fmt"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/aybabtme/s3-cas-checker/internal/history"
)

// absent is the register's state before anything was written.
const absent = ""

// RegisterModel is a single object written with If-Match (CAS) and If-None-Match: * (Create).
// States are the object's body; every write in a run uses a body no other write uses,
// so a body identifies exactly one write, and its ETag identifies it too.
//
// A 412 is checked as strictly as a 200: the store may refuse a CAS only if the
// object no longer holds the expected value, and a Create only if the object exists.
func RegisterModel(initial string) porcupine.Model {
	nm := &porcupine.NondeterministicModel{
		Init: func() []interface{} { return []interface{}{initial} },
		Step: func(state, input, output interface{}) []interface{} {
			s := state.(string)
			op := input.(history.Op)
			switch op.Kind {
			case history.Read:
				if op.Outcome != history.OK {
					return []interface{}{s}
				}
				if op.Value == s {
					return []interface{}{s}
				}
				return nil
			case history.CAS:
				return stepWrite(s, op, s == op.Expect)
			case history.Create:
				return stepWrite(s, op, s == absent)
			}
			return nil
		},
		Equal: func(a, b interface{}) bool { return a.(string) == b.(string) },
		DescribeOperation: func(input, output interface{}) string {
			op := input.(history.Op)
			switch op.Kind {
			case history.Read:
				return fmt.Sprintf("read -> %q (%s)", op.Value, op.Outcome)
			case history.CAS:
				return fmt.Sprintf("cas %q -> %q (%s)", op.Expect, op.Value, op.Outcome)
			default:
				return fmt.Sprintf("create %q (%s)", op.Value, op.Outcome)
			}
		},
		DescribeState: func(state interface{}) string { return fmt.Sprintf("%q", state.(string)) },
	}
	return nm.ToModel()
}

// stepWrite applies a conditional write whose precondition holds iff holds.
func stepWrite(s string, op history.Op, holds bool) []interface{} {
	switch op.Outcome {
	case history.OK:
		if holds {
			return []interface{}{op.Value}
		}
		return nil // acknowledged although its precondition was false: a lost update
	case history.Fail:
		if holds {
			return nil // refused although its precondition held: a spurious 412
		}
		return []interface{}{s}
	default: // Info: it may have happened or not
		if holds {
			return []interface{}{s, op.Value}
		}
		return []interface{}{s}
	}
}

// Linearizable is porcupine's verdict on a history.
type Linearizable string

const (
	Yes     Linearizable = "yes"
	No      Linearizable = "no"
	Unknown Linearizable = "unknown" // the search ran out of time
)

// Register checks a register history. The returned info feeds porcupine.Visualize.
func Register(initial string, ops []history.Op, timeout time.Duration) (Linearizable, porcupine.LinearizationInfo) {
	pops := make([]porcupine.Operation, 0, len(ops))
	for _, op := range ops {
		pops = append(pops, porcupine.Operation{ClientId: op.Client, Input: op, Call: op.CallNs, Output: op, Return: op.RetNs})
	}
	res, info := porcupine.CheckOperationsVerbose(RegisterModel(initial), pops, timeout)
	switch res {
	case porcupine.Ok:
		return Yes, info
	case porcupine.Illegal:
		return No, info
	default:
		return Unknown, info
	}
}

// Anomalies are violations visible without a linearizability search.
type Anomalies struct {
	// DoubleCAS lists every expected value that more than one CAS succeeded against:
	// two writers both won against the same ETag, so one of their updates was lost.
	DoubleCAS map[string]int `json:"double_cas,omitempty"`
	// DoubleCreate counts creates acknowledged after the object already existed.
	DoubleCreate int `json:"double_create,omitempty"`
}

// Empty reports whether no anomaly was found.
func (a Anomalies) Empty() bool {
	return len(a.DoubleCAS) == 0 && a.DoubleCreate == 0
}

// Direct finds anomalies that need no search. Values are unique per write, so a value
// can only be replaced once; two acknowledged CAS against it means the store lost one.
func Direct(initial string, ops []history.Op) Anomalies {
	wins := map[string]int{}
	creates := 0
	for _, op := range ops {
		if op.Outcome != history.OK {
			continue
		}
		switch op.Kind {
		case history.CAS:
			wins[op.Expect]++
		case history.Create:
			creates++
		}
	}
	var a Anomalies
	for v, n := range wins {
		if n > 1 {
			if a.DoubleCAS == nil {
				a.DoubleCAS = map[string]int{}
			}
			a.DoubleCAS[v] = n
		}
	}
	// the object exists when the run starts unless initial is absent, so at most one create may win, and only then
	allowed := 0
	if initial == absent {
		allowed = 1
	}
	if creates > allowed {
		a.DoubleCreate = creates - allowed
	}
	return a
}
