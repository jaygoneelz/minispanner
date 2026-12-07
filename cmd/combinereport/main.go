// Command combinereport merges Task 13's TLC model-checking output, Task
// 14's Elle consistency-check report and the chaos suite's own
// fault-injection metadata into the single report/latest.json shape Task 16
// reads: {commit, opCount, partitionsInjected, tlcResult, elleViolations}.
//
// Usage:
//
//	combinereport \
//	  -elle-report <path to check.clj's report JSON> \
//	  -chaos-meta <path to the chaos test's history_meta.json> \
//	  -tlc-log <path to TLC's captured stdout/stderr> \
//	  -out <path to write the combined report to>
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
)

// elleReport mirrors the JSON object verification/elle/check.clj writes:
// {commit, opCount, partitionsInjected, violations}. partitionsInjected is
// read here only to preserve round-tripping; it is always 0 in check.clj's
// own output (see its doc comment — the history JSON it reads carries no
// fault-injection metadata), so the combined report's real value comes from
// chaosMeta instead.
type elleReport struct {
	Commit             string        `json:"commit"`
	OpCount            int           `json:"opCount"`
	PartitionsInjected int           `json:"partitionsInjected"`
	Violations         []interface{} `json:"violations"`
}

// chaosMeta mirrors the JSON object internal/chaos's
// TestChaosSuite_ExportsHistoryForCI writes to history_meta.json.
type chaosMeta struct {
	PartitionsInjected int `json:"partitionsInjected"`
	SkewEventsInjected int `json:"skewEventsInjected"`
}

// combinedReport is the report/latest.json shape Task 16 reads.
type combinedReport struct {
	Commit             string        `json:"commit"`
	OpCount            int           `json:"opCount"`
	PartitionsInjected int           `json:"partitionsInjected"`
	TLCResult          string        `json:"tlcResult"`
	ElleViolations     []interface{} `json:"elleViolations"`
}

// tlcResult inspects TLC's captured output and classifies it as "pass" or
// "fail". TLC's own exit code is the more direct signal and is checked by
// the workflow step that runs it (via `tee`'s PIPESTATUS, since output must
// also be captured to a log file); this is a second, independent check
// against the log text itself, so a combine run given a stale or
// empty log can't silently report "pass".
func tlcResult(log string) string {
	switch {
	case strings.Contains(log, "Model checking completed. No error has been found."):
		return "pass"
	case strings.Contains(log, "Error:"):
		return "fail"
	default:
		return "unknown"
	}
}

func run() error {
	elleReportPath := flag.String("elle-report", "", "path to check.clj's report JSON")
	chaosMetaPath := flag.String("chaos-meta", "", "path to the chaos test's history_meta.json")
	tlcLogPath := flag.String("tlc-log", "", "path to TLC's captured stdout/stderr")
	outPath := flag.String("out", "", "path to write the combined report to")
	flag.Parse()

	if *elleReportPath == "" || *chaosMetaPath == "" || *tlcLogPath == "" || *outPath == "" {
		return fmt.Errorf("all of -elle-report, -chaos-meta, -tlc-log and -out are required")
	}

	elleData, err := os.ReadFile(*elleReportPath)
	if err != nil {
		return fmt.Errorf("reading elle report: %w", err)
	}
	var elle elleReport
	if err := json.Unmarshal(elleData, &elle); err != nil {
		return fmt.Errorf("parsing elle report: %w", err)
	}

	metaData, err := os.ReadFile(*chaosMetaPath)
	if err != nil {
		return fmt.Errorf("reading chaos metadata: %w", err)
	}
	var meta chaosMeta
	if err := json.Unmarshal(metaData, &meta); err != nil {
		return fmt.Errorf("parsing chaos metadata: %w", err)
	}

	tlcLog, err := os.ReadFile(*tlcLogPath)
	if err != nil {
		return fmt.Errorf("reading TLC log: %w", err)
	}

	violations := elle.Violations
	if violations == nil {
		violations = []interface{}{}
	}

	combined := combinedReport{
		Commit:             elle.Commit,
		OpCount:            elle.OpCount,
		PartitionsInjected: meta.PartitionsInjected,
		TLCResult:          tlcResult(string(tlcLog)),
		ElleViolations:     violations,
	}

	out, err := json.MarshalIndent(combined, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling combined report: %w", err)
	}
	out = append(out, '\n')

	if err := os.WriteFile(*outPath, out, 0o644); err != nil {
		return fmt.Errorf("writing combined report: %w", err)
	}

	fmt.Printf("wrote %s: commit=%s opCount=%d partitionsInjected=%d tlcResult=%s elleViolations=%d\n",
		*outPath, combined.Commit, combined.OpCount, combined.PartitionsInjected, combined.TLCResult, len(combined.ElleViolations))
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "combinereport:", err)
		os.Exit(1)
	}
}
