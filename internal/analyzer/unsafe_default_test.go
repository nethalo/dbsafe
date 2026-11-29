package analyzer

// unsafe_default_test.go covers ADD COLUMN with a DEFAULT expression MySQL rejects
// (issue #60):
//   - nondeterministic functions (UUID(), RAND(), ...): ERROR 1674 under ROW/MIXED
//     binlog format, even with log_bin=OFF and on an empty table, any ALGORITHM;
//   - functions never allowed in a DEFAULT (SLEEP(), VERSION(), GET_LOCK(), ...): ERROR 3770.
// Verified on MySQL 8.0.28, 8.0.46 and 8.4.13.

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

const unsafeDefaultMarker = "MySQL will reject this statement with ERROR"

func TestUnsafeDefault_WarnsAndRequiresRewrite(t *testing.T) {
	cases := []struct {
		sql   string
		size  int64
		musts []string // substrings the warning must contain
	}{
		{"ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID())", 1 << 20, []string{"UUID()", "1674", "SET DEFAULT"}},
		{"alter table test add column r double default (rand(1))", 1 << 20, []string{"RAND()", "1674", "SET DEFAULT"}},
		{"ALTER TABLE test ADD COLUMN d DATETIME DEFAULT (SYSDATE())", 1 << 20, []string{"SYSDATE()", "1674"}},
		{"ALTER TABLE test ADD COLUMN w VARCHAR(64) DEFAULT (CURRENT_USER)", 1 << 20, []string{"CURRENT_USER()", "1674", "3770"}},
		{"ALTER TABLE test ADD COLUMN (x INT, u VARCHAR(36) DEFAULT (UUID()))", 1 << 20, []string{"UUID()", "1674"}},
		{"ALTER TABLE test ADD COLUMN x INT, ADD COLUMN u VARCHAR(36) DEFAULT (UUID())", 1 << 20, []string{"UUID()", "1674"}},
		{"ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID())", 2 << 30, []string{"UUID()", "1674"}}, // large table: no gh-ost
		{"ALTER TABLE test ADD COLUMN x INT DEFAULT (SLEEP(0))", 1 << 20, []string{"SLEEP()", "3770", "not allowed"}},
		{"ALTER TABLE test ADD COLUMN x INT DEFAULT (GET_LOCK('a', 0))", 1 << 20, []string{"GET_LOCK()", "3770"}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r := analyzeSQL(t, tc.sql, v8_0_35, tc.size)
			if r.Risk != RiskDangerous {
				t.Errorf("Risk = %s, want DANGEROUS", r.Risk)
			}
			if r.Method != ExecRewrite {
				t.Errorf("Method = %s, want %s", r.Method, ExecRewrite)
			}
			if r.ExecutionCommand != "" || r.AlternativeMethod != "" || r.AlternativeExecutionCommand != "" {
				t.Errorf("online-tool recommendation left in place: cmd=%q alt=%q altcmd=%q",
					r.ExecutionCommand, r.AlternativeMethod, r.AlternativeExecutionCommand)
			}
			var w string
			for _, x := range r.Warnings {
				if strings.Contains(x, unsafeDefaultMarker) {
					w = x
				}
			}
			if w == "" {
				t.Fatalf("Warnings = %v, want one containing %q", r.Warnings, unsafeDefaultMarker)
			}
			for _, must := range tc.musts {
				if !strings.Contains(w, must) {
					t.Errorf("warning %q does not mention %q", w, must)
				}
			}
			if n := strings.Count(strings.Join(r.Warnings, "\n"), unsafeDefaultMarker); n != 1 {
				t.Errorf("rejection warning appears %d times, want 1", n)
			}
			if hasWarning(r, "copies the whole table") {
				t.Errorf("Warnings still include the contradictory COPY warning: %v", r.Warnings)
			}
			if r.DiskEstimate != nil {
				t.Errorf("DiskEstimate = %+v, want nil: no copy is made for a rejected statement", r.DiskEstimate)
			}
			if r.RollbackSQL != "" || !strings.HasPrefix(r.RollbackNotes, "Nothing to roll back") {
				t.Errorf("Rollback = %q / %q, want no SQL and a 'Nothing to roll back' note", r.RollbackSQL, r.RollbackNotes)
			}
			if !strings.HasPrefix(r.Recommendation, "Do not run this ALTER as written") {
				t.Errorf("Recommendation = %q, want it to say not to run the ALTER", r.Recommendation)
			}
		})
	}
}

// On Galera with TOI, no "run it node by node with RSU" advice for a rejected statement.
func TestUnsafeDefault_NoGaleraRSUAdvice(t *testing.T) {
	parsed, err := parser.Parse("ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID())")
	if err != nil {
		t.Fatal(err)
	}
	input := ddlInput(parsed.DDLOp, v8_0_35, 2<<30, topology.Galera)
	input.Parsed = parsed
	input.Topo.GaleraOSUMethod = "TOI"
	input.Topo.GaleraClusterSize = 3
	r := Analyze(input)
	for _, w := range r.ClusterWarnings {
		if strings.Contains(w, "RSU") {
			t.Errorf("ClusterWarnings suggest RSU for a rejected statement: %q", w)
		}
	}
	if r.Method != ExecRewrite || r.ExecutionCommand != "" {
		t.Errorf("Method=%s cmd=%q, want REWRITE_REQUIRED and no command", r.Method, r.ExecutionCommand)
	}
}

// An explicit ALGORITHM= must not add a second, contradicting error code.
func TestUnsafeDefault_NoAlgorithmNoise(t *testing.T) {
	r := analyzeSQL(t, "ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID()), ALGORITHM=INSTANT", v8_0_35, 1<<20)
	if hasWarning(r, "ER_ALTER_OPERATION_NOT_SUPPORTED") {
		t.Errorf("unexpected ALGORITHM warning next to the rejection: %v", r.Warnings)
	}
	if !hasWarning(r, unsafeDefaultMarker) {
		t.Errorf("Warnings = %v, want the rejection warning", r.Warnings)
	}
}

// --idempotent must not wrap a statement MySQL rejects.
func TestUnsafeDefault_NoIdempotentSP(t *testing.T) {
	parsed, err := parser.Parse("ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID())")
	if err != nil {
		t.Fatal(err)
	}
	sp, warn := GenerateIdempotentSP(parsed, "testdb", "test")
	if sp != "" {
		t.Errorf("idempotent SP generated for a rejected statement:\n%s", sp)
	}
	if !strings.Contains(warn, "UUID()") {
		t.Errorf("warning = %q, want it to name UUID()", warn)
	}
}

// Functions MySQL accepts in a DEFAULT, and stored functions that only share a name:
// no rejection warning.
func TestUnsafeDefault_AcceptedNotFlagged(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN d DATETIME DEFAULT (NOW())",
		"ALTER TABLE test ADD COLUMN d DATE DEFAULT (CURRENT_DATE)",
		"ALTER TABLE test ADD COLUMN c BIGINT DEFAULT (CONNECTION_ID())",
		"ALTER TABLE test ADD COLUMN c VARCHAR(64) DEFAULT (CURRENT_ROLE())",
		"ALTER TABLE test ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
		"ALTER TABLE test ADD COLUMN c VARCHAR(16) DEFAULT ('rand()')",
	} {
		r := analyzeSQL(t, sql, v8_0_35, 1<<20)
		if hasWarning(r, unsafeDefaultMarker) {
			t.Errorf("%s: unexpected rejection warning: %v", sql, r.Warnings)
		}
		if r.Method == ExecRewrite || r.Risk == RiskDangerous {
			t.Errorf("%s: Method=%s Risk=%s, want a runnable small COPY", sql, r.Method, r.Risk)
		}
	}
}
