package analyzer

// unsafe_default_test.go covers ADD COLUMN with a nondeterministic expression
// default such as DEFAULT (UUID()) (issue #60). MySQL rejects the statement with
// ERROR 1674 under ROW/MIXED binlog format — even with log_bin=OFF — whatever the
// ALGORITHM. Verified on 8.0.28, 8.0.46 and 8.4.13.

import (
	"strings"
	"testing"
)

const unsafeDefaultMarker = "MySQL will reject this statement"

func TestUnsafeDefault_WarnsAndIsDangerous(t *testing.T) {
	cases := []struct {
		sql  string
		fn   string
		size int64
	}{
		{"ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID())", "UUID()", 1 << 20},
		{"alter table test add column r double default (rand())", "RAND()", 1 << 20},
		{"ALTER TABLE test ADD COLUMN d DATETIME DEFAULT (SYSDATE())", "SYSDATE()", 1 << 20},
		{"ALTER TABLE test ADD COLUMN (x INT, u VARCHAR(36) DEFAULT (UUID()))", "UUID()", 1 << 20},
		{"ALTER TABLE test ADD COLUMN x INT, ADD COLUMN u VARCHAR(36) DEFAULT (UUID())", "UUID()", 1 << 20},
		{"ALTER TABLE test ADD COLUMN u VARCHAR(36) DEFAULT (UUID())", "UUID()", 2 << 30}, // large table
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			r := analyzeSQL(t, tc.sql, v8_0_35, tc.size)
			if r.Risk != RiskDangerous {
				t.Errorf("Risk = %s, want DANGEROUS", r.Risk)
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
			for _, must := range []string{tc.fn, "1674", "SET DEFAULT"} {
				if !strings.Contains(w, must) {
					t.Errorf("warning %q does not mention %q", w, must)
				}
			}
			if n := strings.Count(strings.Join(r.Warnings, "\n"), unsafeDefaultMarker); n != 1 {
				t.Errorf("unsafe-default warning appears %d times, want 1", n)
			}
			if hasWarning(r, "copies the whole table") {
				t.Errorf("Warnings still include the contradictory COPY warning: %v", r.Warnings)
			}
			if r.Recommendation == "" {
				t.Error("Recommendation is empty")
			}
			if strings.Contains(r.Recommendation, "Safe to run") || strings.Contains(r.Recommendation, "Execute directly") {
				t.Errorf("Recommendation says it can run: %q", r.Recommendation)
			}
		})
	}
}

// Deterministic or connection-scoped functions are accepted by MySQL: no warning.
func TestUnsafeDefault_AcceptedFunctionsNotFlagged(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN d DATETIME DEFAULT (NOW())",
		"ALTER TABLE test ADD COLUMN d DATE DEFAULT (CURRENT_DATE)",
		"ALTER TABLE test ADD COLUMN c BIGINT DEFAULT (CONNECTION_ID())",
		"ALTER TABLE test ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
		"ALTER TABLE test ADD COLUMN c VARCHAR(16) DEFAULT ('rand()')",
	} {
		r := analyzeSQL(t, sql, v8_0_35, 1<<20)
		if hasWarning(r, unsafeDefaultMarker) {
			t.Errorf("%s: unexpected unsafe-default warning: %v", sql, r.Warnings)
		}
		if r.Risk == RiskDangerous {
			t.Errorf("%s: Risk = DANGEROUS, want less for a small COPY", sql)
		}
	}
}
