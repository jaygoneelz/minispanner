package chaos

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"sync"
	"time"
)

// Operation is one client operation performed against the cluster during a
// chaos run: a key read or write, its value, when it started and ended, and
// whether it succeeded.
type Operation struct {
	Type  string
	Key   string
	Value []byte
	Start time.Time
	End   time.Time
	Ok    bool
}

// Recorder collects Operations performed during a chaos run and exports them
// as JSON for later consistency checking. It is safe for concurrent use.
type Recorder struct {
	mu  sync.Mutex
	ops []Operation
}

// Record appends op to the recorded history. It is safe to call from
// multiple goroutines concurrently.
func (r *Recorder) Record(op Operation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, op)
}

// exportedOperation is the exact JSON shape ExportJSON writes for one
// Operation. See the doc comment on ExportJSON for the field-by-field
// contract the Elle-based checker (verification/elle/check.clj) relies on.
type exportedOperation struct {
	Type  string `json:"type"`
	Key   string `json:"key"`
	Value string `json:"value"`
	Start string `json:"start"`
	End   string `json:"end"`
	Ok    bool   `json:"ok"`
}

// ExportJSON writes the recorded operation history to path as a JSON array,
// in the order the operations were Recorded. This shape is load-bearing:
// verification/elle/check.clj (a Clojure/Elle-based consistency checker)
// parses this file unchanged, so it must not change without updating that
// consumer too.
//
// Each element of the array is an object with exactly these fields:
//
//	{
//	  "type":  string,  // the Operation's Type verbatim, e.g. "read" or "write"
//	  "key":   string,  // the Operation's Key verbatim
//	  "value": string,  // standard base64 (RFC 4648) encoding of Operation.Value;
//	                     // a nil or empty Value encodes as "" (zero-length base64)
//	  "start": string,  // Operation.Start formatted with time.RFC3339Nano, UTC-or-local
//	                     // as the recorded time.Time carries it (location is preserved
//	                     // in the offset, not normalized)
//	  "end":   string,  // Operation.End, formatted the same way as "start"
//	  "ok":    bool     // Operation.Ok verbatim; always present (never omitted),
//	                     // so "false" unambiguously means the operation failed rather
//	                     // than that the field was absent
//	}
//
// The array is written in recording order, which is also Start-time order
// for any single Recorder used as intended (one Record call per completed
// operation). There is no wrapping object: the top-level JSON value is the
// array itself.
func (r *Recorder) ExportJSON(path string) error {
	r.mu.Lock()
	ops := make([]Operation, len(r.ops))
	copy(ops, r.ops)
	r.mu.Unlock()

	out := make([]exportedOperation, len(ops))
	for i, op := range ops {
		out[i] = exportedOperation{
			Type:  op.Type,
			Key:   op.Key,
			Value: base64.StdEncoding.EncodeToString(op.Value),
			Start: op.Start.Format(time.RFC3339Nano),
			End:   op.End.Format(time.RFC3339Nano),
			Ok:    op.Ok,
		}
	}

	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
