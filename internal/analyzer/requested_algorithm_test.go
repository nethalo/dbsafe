package analyzer

// requested_algorithm_test.go covers issue #72: when the statement itself asks for a valid
// but more expensive ALGORITHM (or a stricter LOCK), MySQL does what is asked, so the
// classification, risk and disk estimate must describe that, while the suggested DDL and
// the warning keep pointing at the cheaper mode. Verified on MySQL 8.0.28, 8.0.46 and
// 8.4.13 (InnoDB TABLE_ID, rows affected):
//   - ADD COLUMN ..., ALGORITHM=INPLACE: INPLACE with a rebuild; SET DEFAULT: no rebuild;
//   - ALGORITHM=COPY on anything: COPY (rows copied, rebuild);
//   - LOCK=... without ALGORITHM does not move an INSTANT operation off INSTANT, but it
//     is honored by an INPLACE one (ADD INDEX, LOCK=SHARED blocks writes).

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

func requestedInput(t *testing.T, sql string) Input {
	t.Helper()
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	input := ddlInput(parsed.DDLOp, v8_0_35, 200<<20, topology.Standalone)
	input.Parsed = parsed
	return input
}

func TestRequestedAlgorithmLock_DescribesWhatRuns(t *testing.T) {
	tests := []struct {
		sql      string
		algo     Algorithm
		lock     LockLevel
		rebuild  bool
		warn     string // substring of a warning, "" for none expected
		suggests string // substring of OptimizedDDL, "" to skip
	}{
		{"ALTER TABLE test ADD COLUMN n INT, ALGORITHM=INPLACE", AlgoInplace, LockNone, true, "more expensive", "ALGORITHM=INSTANT"},
		{"ALTER TABLE test ADD COLUMN n INT, ALGORITHM=INPLACE, LOCK=NONE", AlgoInplace, LockNone, true, "more expensive", "ALGORITHM=INSTANT"},
		{"alter table test add column n int, algorithm inplace", AlgoInplace, LockNone, true, "more expensive", ""},
		{"ALTER TABLE test ALTER COLUMN existing_col SET DEFAULT 'x', ALGORITHM=INPLACE", AlgoInplace, LockNone, false, "more expensive", ""},
		{"ALTER TABLE test ADD COLUMN n INT, ALGORITHM=COPY", AlgoCopy, LockShared, true, "more expensive", "ALGORITHM=INSTANT"},
		{"ALTER TABLE test ADD COLUMN n INT, ALGORITHM=COPY, LOCK=EXCLUSIVE", AlgoCopy, LockExclusive, true, "more expensive", ""},
		{"ALTER TABLE test ADD INDEX k2 (existing_col), ALGORITHM=COPY", AlgoCopy, LockShared, true, "more expensive", ""},
		{"ALTER TABLE test ADD INDEX k2 (existing_col), LOCK=SHARED", AlgoInplace, LockShared, false, "blocks more than necessary", ""},
		{"ALTER TABLE test ADD INDEX k2 (existing_col), LOCK=EXCLUSIVE", AlgoInplace, LockExclusive, false, "blocks more than necessary", ""},
		{"ALTER TABLE test ADD COLUMN n INT, ALTER COLUMN existing_col SET DEFAULT 'x', ALGORITHM=INPLACE", AlgoInplace, LockNone, true, "more expensive", ""},
		// LOCK without ALGORITHM keeps an INSTANT operation INSTANT.
		{"ALTER TABLE test ADD COLUMN n INT, LOCK=SHARED", AlgoInstant, LockNone, false, "", ""},
		{"ALTER TABLE test ADD COLUMN n INT, LOCK=EXCLUSIVE", AlgoInstant, LockNone, false, "", ""},
		// DEFAULT requests change nothing.
		{"ALTER TABLE test ADD COLUMN n INT, ALGORITHM=DEFAULT, LOCK=DEFAULT", AlgoInstant, LockNone, false, "", ""},
		// A request that MySQL rejects leaves the verdict alone (warning only).
		{"ALTER TABLE test MODIFY COLUMN existing_col BIGINT, ALGORITHM=INPLACE", AlgoCopy, LockShared, true, "not supported", ""},
		{"ALTER TABLE test ADD INDEX k2 (existing_col), ALGORITHM=COPY, LOCK=NONE", AlgoCopy, LockShared, true, "LOCK=NONE is not supported", ""},
	}
	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			r := Analyze(requestedInput(t, tt.sql))
			c := r.Classification
			if c.Algorithm != tt.algo || c.Lock != tt.lock || c.RebuildsTable != tt.rebuild {
				t.Errorf("%s/%s/rebuild=%v, want %s/%s/rebuild=%v", c.Algorithm, c.Lock, c.RebuildsTable, tt.algo, tt.lock, tt.rebuild)
			}
			if tt.warn != "" && !hasWarning(r, tt.warn) {
				t.Errorf("Warnings = %v, want one containing %q", r.Warnings, tt.warn)
			}
			if tt.warn == "" {
				for _, w := range r.Warnings {
					if strings.Contains(w, "Requested") {
						t.Errorf("unexpected warning %q", w)
					}
				}
			}
			if tt.suggests != "" && !strings.Contains(r.OptimizedDDL, tt.suggests) {
				t.Errorf("OptimizedDDL = %q, want it to suggest %q", r.OptimizedDDL, tt.suggests)
			}
		})
	}
}

// The risk, recommendation and disk estimate follow what runs, not what could run.
func TestRequestedAlgorithmLock_RiskAndDisk(t *testing.T) {
	r := Analyze(requestedInput(t, "ALTER TABLE test ADD COLUMN n INT, ALGORITHM=COPY"))
	if r.Risk == RiskSafe {
		t.Errorf("COPY requested: risk = SAFE, want CAUTION or worse")
	}
	if strings.Contains(r.Recommendation, "INSTANT algorithm") {
		t.Errorf("Recommendation describes INSTANT: %q", r.Recommendation)
	}
	if r.DiskEstimate == nil {
		t.Errorf("COPY requested on a 200 MB table: no disk estimate")
	}

	r = Analyze(requestedInput(t, "ALTER TABLE test ADD INDEX k2 (existing_col), LOCK=SHARED"))
	if r.Risk == RiskSafe {
		t.Errorf("LOCK=SHARED on ADD INDEX blocks writes: risk = SAFE")
	}

	// Without a request nothing changes.
	r = Analyze(requestedInput(t, "ALTER TABLE test ADD COLUMN n INT"))
	if r.Classification.Algorithm != AlgoInstant || r.Risk != RiskSafe || r.DiskEstimate != nil {
		t.Errorf("no request: %s risk=%s disk=%v", r.Classification.Algorithm, r.Risk, r.DiskEstimate)
	}
}

// Version check: before 8.0.12 ADD COLUMN is not INSTANT, so ALGORITHM=INPLACE is not an
// escalation there and must not produce the "more expensive" warning.
func TestRequestedAlgorithmLock_NoEscalationWhenAlreadyInplace(t *testing.T) {
	in := requestedInput(t, "ALTER TABLE test ADD COLUMN n INT, ALGORITHM=INPLACE")
	in.Version = mysql.ServerVersion{Major: 8, Minor: 0, Patch: 5}
	r := Analyze(in)
	if r.Classification.Algorithm != AlgoInplace || hasWarning(r, "more expensive") {
		t.Errorf("8.0.5: %s warnings=%v", r.Classification.Algorithm, r.Warnings)
	}
}

// Review follow-ups: texts and the per-sub-op breakdown follow what runs.
func TestRequestedAlgorithmLock_TextsAndBreakdown(t *testing.T) {
	// LOCK=EXCLUSIVE blocks reads too: the recommendation must not say reads are allowed.
	for _, sql := range []string{
		"ALTER TABLE test ADD INDEX k2 (existing_col), LOCK=EXCLUSIVE",
		"ALTER TABLE test ADD COLUMN n INT, ALGORITHM=COPY, LOCK=EXCLUSIVE",
	} {
		r := Analyze(requestedInput(t, sql))
		if strings.Contains(strings.ToLower(r.Recommendation), "reads allowed") || !strings.Contains(r.Recommendation, "reads and writes blocked") {
			t.Errorf("%s: Recommendation = %q, want it to say reads and writes are blocked", sql, r.Recommendation)
		}
	}
	// A rejected LOCK names the lock that is actually required.
	r := Analyze(requestedInput(t, "ALTER TABLE test ADD INDEX k2 (existing_col), ALGORITHM=COPY, LOCK=NONE"))
	if !hasWarning(r, "requires LOCK=SHARED") || hasWarning(r, "requires LOCK=NONE") {
		t.Errorf("Warnings = %v, want 'requires LOCK=SHARED'", r.Warnings)
	}
	// A needless ALGORITHM=COPY: the recommendation first says to remove it.
	r = Analyze(requestedInput(t, "ALTER TABLE test ADD COLUMN n INT, ALGORITHM=COPY"))
	if !strings.HasPrefix(r.Recommendation, "Remove ALGORITHM=COPY") || !strings.Contains(r.Recommendation, "INSTANT") {
		t.Errorf("Recommendation = %q, want it to start with the advice to remove ALGORITHM=COPY", r.Recommendation)
	}
	// Compound: no sub-operation is cheaper than what the statement runs.
	for _, tc := range []struct {
		sql  string
		want Algorithm
	}{
		{"ALTER TABLE test ADD COLUMN n INT, ALTER COLUMN existing_col SET DEFAULT 'x', ALGORITHM=INPLACE", AlgoInplace},
		{"ALTER TABLE test ADD COLUMN n INT, ADD INDEX k2 (existing_col), ALGORITHM=COPY", AlgoCopy},
	} {
		r := Analyze(requestedInput(t, tc.sql))
		if r.Classification.Algorithm != tc.want {
			t.Fatalf("%s: combined %s, want %s", tc.sql, r.Classification.Algorithm, tc.want)
		}
		for i, sr := range r.SubOpResults {
			if sr.Classification.Algorithm != tc.want {
				t.Errorf("%s: sub-op %d (%s) = %s, want %s", tc.sql, i, sr.Op, sr.Classification.Algorithm, tc.want)
			}
		}
	}
	// ALGORITHM=INPLACE on a compound: the ADD COLUMN sub-op rebuilds, SET DEFAULT does not.
	r = Analyze(requestedInput(t, "ALTER TABLE test ADD COLUMN n INT, ALTER COLUMN existing_col SET DEFAULT 'x', ALGORITHM=INPLACE"))
	if !r.SubOpResults[0].Classification.RebuildsTable || r.SubOpResults[1].Classification.RebuildsTable {
		t.Errorf("sub-op rebuild flags = %v/%v, want true/false",
			r.SubOpResults[0].Classification.RebuildsTable, r.SubOpResults[1].Classification.RebuildsTable)
	}
}

// Second review: stricter lock in the breakdown and its warning; no dangling recommendation.
func TestRequestedAlgorithmLock_LockBreakdownAndWarning(t *testing.T) {
	r := Analyze(requestedInput(t, "ALTER TABLE test ADD INDEX k2 (existing_col), ADD COLUMN n INT, LOCK=SHARED"))
	if r.Classification.Lock != LockShared {
		t.Fatalf("lock = %s, want SHARED", r.Classification.Lock)
	}
	for i, sr := range r.SubOpResults {
		if sr.Classification.Lock != LockShared {
			t.Errorf("sub-op %d (%s) lock = %s, want SHARED", i, sr.Op, sr.Classification.Lock)
		}
	}
	if !hasWarning(r, "blocks more than necessary") {
		t.Errorf("Warnings = %v, want the stricter-lock warning", r.Warnings)
	}
	// An INSTANT operation ignores LOCK=: no stricter-lock warning there.
	r = Analyze(requestedInput(t, "ALTER TABLE test ADD COLUMN n INT, LOCK=SHARED"))
	if hasWarning(r, "blocks more than necessary") {
		t.Errorf("INSTANT op: unexpected warning %v", r.Warnings)
	}
	// A statement already DANGEROUS for another reason gets no half sentence.
	r = Analyze(requestedInput(t, "ALTER TABLE test ADD COLUMN existing_col INT, ALGORITHM=INPLACE"))
	if strings.HasSuffix(strings.TrimSpace(r.Recommendation), "As written:") {
		t.Errorf("Recommendation ends with a dangling 'As written:': %q", r.Recommendation)
	}
}
