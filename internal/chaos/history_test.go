package chaos

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRecorder_ExportsValidJSONHistory(t *testing.T) {
	r := &Recorder{}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(10 * time.Millisecond)

	r.Record(Operation{
		Type:  "write",
		Key:   "foo",
		Value: []byte("bar"),
		Start: start,
		End:   end,
		Ok:    true,
	})
	r.Record(Operation{
		Type:  "read",
		Key:   "foo",
		Value: nil,
		Start: end,
		End:   end.Add(5 * time.Millisecond),
		Ok:    false,
	})

	dir := t.TempDir()
	path := filepath.Join(dir, "history.json")

	if err := r.ExportJSON(path); err != nil {
		t.Fatalf("ExportJSON returned error: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read exported file: %v", err)
	}

	var decoded []exportedOperation
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("exported file is not valid JSON matching the documented shape: %v", err)
	}

	if len(decoded) != 2 {
		t.Fatalf("expected 2 recorded operations, got %d", len(decoded))
	}

	first := decoded[0]
	if first.Type != "write" || first.Key != "foo" || first.Ok != true {
		t.Fatalf("unexpected first operation: %+v", first)
	}
	if first.Value != "YmFy" { // base64("bar")
		t.Fatalf("expected base64-encoded value %q, got %q", "YmFy", first.Value)
	}
	if first.Start != start.Format(time.RFC3339Nano) {
		t.Fatalf("expected RFC3339Nano start timestamp %q, got %q", start.Format(time.RFC3339Nano), first.Start)
	}

	second := decoded[1]
	if second.Ok != false {
		t.Fatalf("expected second operation Ok=false, got %+v", second)
	}
	if second.Value != "" {
		t.Fatalf("expected empty-string value for nil Value, got %q", second.Value)
	}
}
