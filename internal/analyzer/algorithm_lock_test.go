package analyzer

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

// Issue #57: explicit ALGORITHM=/LOCK= clauses in the input statement.

func TestStripAlgorithmLockClauses(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "trailing algorithm and lock",
			in:   "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INPLACE, LOCK=NONE",
			want: "ALTER TABLE t ADD COLUMN c INT",
		},
		{
			name: "leading algorithm and lock",
			in:   "ALTER TABLE t ALGORITHM=COPY, LOCK=EXCLUSIVE, ADD COLUMN c INT",
			want: "ALTER TABLE t ADD COLUMN c INT",
		},
		{
			name: "no equals sign",
			in:   "ALTER TABLE t ADD COLUMN c INT, ALGORITHM INPLACE, LOCK NONE",
			want: "ALTER TABLE t ADD COLUMN c INT",
		},
		{
			name: "clause between operations",
			in:   "ALTER TABLE t ADD COLUMN a INT, ALGORITHM=INPLACE, ADD COLUMN b INT",
			want: "ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b INT",
		},
		{
			name: "no clauses present",
			in:   "ALTER TABLE t ADD COLUMN c INT",
			want: "ALTER TABLE t ADD COLUMN c INT",
		},
		{
			name: "column named lock is untouched",
			in:   "ALTER TABLE t ADD COLUMN `lock` INT, ADD COLUMN c INT",
			want: "ALTER TABLE t ADD COLUMN `lock` INT, ADD COLUMN c INT",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stripAlgorithmLockClauses(tt.in); got != tt.want {
				t.Errorf("stripAlgorithmLockClauses(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestBuildOptimizedDDL_NoDuplicateClauses(t *testing.T) {
	c := DDLClassification{Algorithm: AlgoInstant, Lock: LockNone}
	got := buildOptimizedDDL("ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INPLACE, LOCK=NONE;", c)
	want := "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"
	if got != want {
		t.Errorf("buildOptimizedDDL = %q, want %q", got, want)
	}
	if strings.Count(strings.ToUpper(got), "ALGORITHM") != 1 {
		t.Errorf("OptimizedDDL contains duplicated ALGORITHM clause: %q", got)
	}
}

// MySQL only accepts LOCK=DEFAULT (or no LOCK clause) with ALGORITHM=INSTANT: any explicit
// LOCK=NONE/SHARED/EXCLUSIVE fails with ERROR 1221 (issue #64, verified on 8.0.28, 8.0.46,
// 8.4.13). INPLACE keeps its LOCK clause.
func TestBuildOptimizedDDL_LockClauseByAlgorithm(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		c    DDLClassification
		want string
	}{
		{"instant: no LOCK clause", "ALTER TABLE t ADD COLUMN c INT", DDLClassification{Algorithm: AlgoInstant, Lock: LockNone},
			"ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"},
		{"instant: user LOCK=NONE stripped", "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT, LOCK=NONE;", DDLClassification{Algorithm: AlgoInstant, Lock: LockNone},
			"ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"},
		{"instant: leading LOCK clause stripped", "ALTER TABLE t LOCK=NONE, ADD COLUMN c INT", DDLClassification{Algorithm: AlgoInstant, Lock: LockNone},
			"ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"},
		{"inplace keeps LOCK=NONE", "ALTER TABLE t ADD INDEX ix (c)", DDLClassification{Algorithm: AlgoInplace, Lock: LockNone},
			"ALTER TABLE t ADD INDEX ix (c), ALGORITHM=INPLACE, LOCK=NONE;"},
		{"inplace keeps LOCK=SHARED", "ALTER TABLE t ADD COLUMN id2 INT AUTO_INCREMENT UNIQUE", DDLClassification{Algorithm: AlgoInplace, Lock: LockShared},
			"ALTER TABLE t ADD COLUMN id2 INT AUTO_INCREMENT UNIQUE, ALGORITHM=INPLACE, LOCK=SHARED;"},
		{"copy: no suggestion", "ALTER TABLE t MODIFY c TEXT", DDLClassification{Algorithm: AlgoCopy, Lock: LockShared}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := buildOptimizedDDL(tt.sql, tt.c); got != tt.want {
				t.Errorf("buildOptimizedDDL = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCheckRequestedAlgorithmLock(t *testing.T) {
	tests := []struct {
		name          string
		reqAlgo       string
		reqLock       string
		classAlgo     Algorithm
		classLock     LockLevel
		wantWarnCount int
		wantSubstring string
	}{
		{
			name:          "requested algorithm unsupported",
			reqAlgo:       "instant",
			classAlgo:     AlgoInplace,
			classLock:     LockNone,
			wantWarnCount: 1,
			wantSubstring: "not supported",
		},
		{
			name:          "requested algorithm too expensive",
			reqAlgo:       "copy",
			classAlgo:     AlgoInstant,
			classLock:     LockNone,
			wantWarnCount: 1,
			wantSubstring: "more expensive",
		},
		{
			name:      "requested algorithm matches",
			reqAlgo:   "inplace",
			classAlgo: AlgoInplace,
			classLock: LockNone,
		},
		{
			name:          "requested lock unsupported",
			reqLock:       "none",
			classAlgo:     AlgoCopy,
			classLock:     LockShared,
			wantWarnCount: 1,
			wantSubstring: "LOCK=NONE is not supported",
		},
		{
			name:      "requested lock ok",
			reqLock:   "shared",
			classAlgo: AlgoInplace,
			classLock: LockNone,
		},
		{
			name:      "algorithm default is ignored",
			reqAlgo:   "default",
			classAlgo: AlgoInplace,
			classLock: LockNone,
		},
		{
			name:          "instant with explicit LOCK=NONE is rejected (1221)",
			reqAlgo:       "instant",
			reqLock:       "none",
			classAlgo:     AlgoInstant,
			classLock:     LockNone,
			wantWarnCount: 1,
			wantSubstring: "ERROR 1221",
		},
		{
			name:          "instant with explicit LOCK=SHARED is rejected (1221)",
			reqAlgo:       "instant",
			reqLock:       "shared",
			classAlgo:     AlgoInstant,
			classLock:     LockNone,
			wantWarnCount: 1,
			wantSubstring: "ERROR 1221",
		},
		{
			name:      "instant with LOCK=DEFAULT is fine",
			reqAlgo:   "instant",
			reqLock:   "default",
			classAlgo: AlgoInstant,
			classLock: LockNone,
		},
		{
			name:      "LOCK=NONE without ALGORITHM is fine",
			reqLock:   "none",
			classAlgo: AlgoInstant,
			classLock: LockNone,
		},
		{
			name:          "instant+LOCK=NONE on an INPLACE-only op: both problems reported",
			reqAlgo:       "instant",
			reqLock:       "none",
			classAlgo:     AlgoInplace,
			classLock:     LockNone,
			wantWarnCount: 2,
			wantSubstring: "not supported",
		},
		{
			name:      "depends classification is not validated",
			reqAlgo:   "instant",
			classAlgo: AlgoDepends,
			classLock: LockNone,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed := &parser.ParsedSQL{
				RequestedAlgorithm: tt.reqAlgo,
				RequestedLock:      tt.reqLock,
			}
			result := &Result{Classification: DDLClassification{Algorithm: tt.classAlgo, Lock: tt.classLock}}
			checkRequestedAlgorithmLock(parsed, result)
			if len(result.Warnings) != tt.wantWarnCount {
				t.Fatalf("Warnings = %v, want %d warning(s)", result.Warnings, tt.wantWarnCount)
			}
			if tt.wantSubstring != "" && !strings.Contains(result.Warnings[0], tt.wantSubstring) {
				t.Errorf("Warnings[0] = %q, want substring %q", result.Warnings[0], tt.wantSubstring)
			}
		})
	}
}

// End-to-end: Parse → Analyze with ALGORITHM/LOCK clauses must classify the real
// operation (not MULTIPLE_OPS/OTHER) and produce a clean OptimizedDDL.
func TestAnalyze_AlterWithAlgorithmLock(t *testing.T) {
	parsed, err := parser.Parse("ALTER TABLE test ADD COLUMN new_col INT, ALGORITHM=INPLACE, LOCK=NONE")
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if parsed.DDLOp != parser.AddColumn {
		t.Fatalf("DDLOp = %v, want ADD_COLUMN", parsed.DDLOp)
	}

	input := ddlInput(parser.AddColumn, mysql.ServerVersion{Major: 8, Minor: 0, Patch: 35}, 1<<20, topology.Standalone)
	input.Parsed = parsed

	result := Analyze(input)
	if result.DDLOp != parser.AddColumn {
		t.Errorf("result.DDLOp = %v, want ADD_COLUMN", result.DDLOp)
	}
	if result.OptimizedDDL != "" && strings.Count(strings.ToUpper(result.OptimizedDDL), "ALGORITHM") != 1 {
		t.Errorf("OptimizedDDL has duplicated ALGORITHM clause: %q", result.OptimizedDDL)
	}
	for _, w := range result.Warnings {
		if strings.Contains(w, "could not be fully parsed") {
			t.Errorf("unexpected parse warning: %q", w)
		}
	}
}

func TestExtractAlterSpec_StripsAlgorithmLock(t *testing.T) {
	got := extractAlterSpec("ALTER TABLE mydb.users ADD COLUMN c INT, ALGORITHM=INPLACE, LOCK=NONE")
	want := "ADD COLUMN c INT"
	if got != want {
		t.Errorf("extractAlterSpec = %q, want %q", got, want)
	}
}
