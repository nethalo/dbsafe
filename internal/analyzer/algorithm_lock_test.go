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

// Hints must not be appended inside a trailing line comment, and a ';' that belongs to a
// literal or comment must survive (review of #68).
func TestBuildOptimizedDDL_TrailingCommentsAndSemicolons(t *testing.T) {
	instant := DDLClassification{Algorithm: AlgoInstant, Lock: LockNone}
	tests := []struct{ name, in, want string }{
		{"trailing -- comment", "ALTER TABLE t ADD COLUMN c INT, LOCK=NONE -- why",
			"ALTER TABLE t ADD COLUMN c INT -- why\n, ALGORITHM=INSTANT;"},
		{"trailing # comment", "ALTER TABLE t ADD COLUMN c INT # why",
			"ALTER TABLE t ADD COLUMN c INT # why\n, ALGORITHM=INSTANT;"},
		{"semicolon inside trailing comment kept", "ALTER TABLE t ADD COLUMN c INT -- note;",
			"ALTER TABLE t ADD COLUMN c INT -- note;\n, ALGORITHM=INSTANT;"},
		{"semicolon inside literal kept", "ALTER TABLE t ADD COLUMN c INT COMMENT 'a;' ;",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'a;', ALGORITHM=INSTANT;"},
		{"several terminators", "ALTER TABLE t ADD COLUMN c INT;; ",
			"ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"},
		{"block comment at the end is fine on the same line", "ALTER TABLE t ADD COLUMN c INT /* x */",
			"ALTER TABLE t ADD COLUMN c INT /* x */, ALGORITHM=INSTANT;"},
		{"terminator followed by a line comment", "ALTER TABLE t ADD COLUMN c INT; -- listo",
			"ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"},
		{"terminator followed by a block comment", "ALTER TABLE t ADD COLUMN c INT; /* x */ ",
			"ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT;"},
		{"versioned comment without hints is kept", "ALTER TABLE t ADD COLUMN c INT /*!80013 COMMENT 'x' */",
			"ALTER TABLE t ADD COLUMN c INT /*!80013 COMMENT 'x' */, ALGORITHM=INSTANT;"},
		{"hint inside a versioned comment: no suggestion", "ALTER TABLE t ADD COLUMN c INT, /*!80013 LOCK=NONE */", ""},
		{"hint inside a versioned comment before the op: no suggestion", "ALTER TABLE t /*!80013 LOCK=NONE, */ ADD COLUMN c INT", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := buildOptimizedDDL(tt.in, instant); got != tt.want {
				t.Errorf("buildOptimizedDDL(%q)\n got  %q\n want %q", tt.in, got, tt.want)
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
			c := DDLClassification{Algorithm: tt.classAlgo, Lock: tt.classLock}
			result := &Result{Classification: c}
			checkRequestedAlgorithmLock(parsed, c, result)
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

// TestStripAlgorithmLockClauses_QuoteAware: only real ALGORITHM=/LOCK= options are removed;
// text inside string literals, quoted identifiers and comments is left untouched (issue #68).
func TestStripAlgorithmLockClauses_QuoteAware(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"comment literal kept", "ALTER TABLE t ADD COLUMN c INT COMMENT 'x, lock none'",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'x, lock none'"},
		{"double-quoted literal kept", `ALTER TABLE t ADD COLUMN c INT COMMENT "x, algorithm=inplace"`,
			`ALTER TABLE t ADD COLUMN c INT COMMENT "x, algorithm=inplace"`},
		{"doubled quote inside literal", "ALTER TABLE t ADD COLUMN c INT COMMENT 'it''s, lock none'",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'it''s, lock none'"},
		{"backslash-escaped quote inside literal", `ALTER TABLE t ADD COLUMN c INT COMMENT 'a\', lock none'`,
			`ALTER TABLE t ADD COLUMN c INT COMMENT 'a\', lock none'`},
		{"string default kept", "ALTER TABLE t ADD COLUMN c VARCHAR(20) DEFAULT 'x, LOCK=NONE'",
			"ALTER TABLE t ADD COLUMN c VARCHAR(20) DEFAULT 'x, LOCK=NONE'"},
		{"backtick identifier kept", "ALTER TABLE t ADD COLUMN `x, lock none` INT",
			"ALTER TABLE t ADD COLUMN `x, lock none` INT"},
		{"block comment kept", "ALTER TABLE t ADD COLUMN c INT /* , LOCK=NONE */",
			"ALTER TABLE t ADD COLUMN c INT /* , LOCK=NONE */"},
		{"real trailing clause after literal removed", "ALTER TABLE t ADD COLUMN c INT COMMENT 'x, lock none', ALGORITHM=INPLACE, LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'x, lock none'"},
		{"real leading clause removed, literal kept", "ALTER TABLE t LOCK=NONE, ADD COLUMN c INT COMMENT 'lock none, x'",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'lock none, x'"},
		{"lowercase with spaces removed", "ALTER TABLE t ADD COLUMN c INT, algorithm = instant",
			"ALTER TABLE t ADD COLUMN c INT"},
		{"no equals sign removed", "ALTER TABLE t ADD COLUMN c INT, LOCK NONE",
			"ALTER TABLE t ADD COLUMN c INT"},
		{"empty literal", "ALTER TABLE t ADD COLUMN c VARCHAR(5) DEFAULT '', LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c VARCHAR(5) DEFAULT ''"},
		{"non-ASCII literal before a clause", "ALTER TABLE t ADD COLUMN c INT COMMENT 'año, lock none', LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'año, lock none'"},
		{"unterminated literal left alone", "ALTER TABLE t ADD COLUMN c INT COMMENT 'x, LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c INT COMMENT 'x, LOCK=NONE"},
		{"block comment glued after clause", "ALTER TABLE t ADD COLUMN c INT, LOCK=NONE/* online */",
			"ALTER TABLE t ADD COLUMN c INT/* online */"},
		{"block comment glued before leading clause", "ALTER TABLE t /*x*/LOCK=NONE, ADD COLUMN c INT",
			"ALTER TABLE t /*x*/ADD COLUMN c INT"},
		{"hash comment glued after clause", "ALTER TABLE t ADD COLUMN c INT, LOCK=NONE#x",
			"ALTER TABLE t ADD COLUMN c INT#x"},
		{"versioned comment never cut", "ALTER TABLE t ADD COLUMN c INT /*!80013 , LOCK=NONE */",
			"ALTER TABLE t ADD COLUMN c INT /*!80013 , LOCK=NONE */"},
		{"versioned comment after comma never cut", "ALTER TABLE t ADD COLUMN c INT, /*!80013 LOCK=NONE */",
			"ALTER TABLE t ADD COLUMN c INT, /*!80013 LOCK=NONE */"},
		{"versioned comment before leading clause never cut", "ALTER TABLE t /*!80013 LOCK=NONE, */ ADD COLUMN c INT",
			"ALTER TABLE t /*!80013 LOCK=NONE, */ ADD COLUMN c INT"},
		{"literal inside versioned comment kept", "ALTER TABLE t ADD COLUMN c INT /*!80013 COMMENT 'x, lock none' */",
			"ALTER TABLE t ADD COLUMN c INT /*!80013 COMMENT 'x, lock none' */"},
		{"block comment between comma and clause", "ALTER TABLE t ADD COLUMN c INT, /* online */ LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c INT"},
		{"line comment between comma and clause", "ALTER TABLE t ADD COLUMN c INT, -- x\n LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c INT"},
		{"clause text inside a line comment kept", "ALTER TABLE t ADD COLUMN c INT -- , LOCK=NONE",
			"ALTER TABLE t ADD COLUMN c INT -- , LOCK=NONE"},
		{"optimizer-hint style comment kept", "ALTER TABLE t ADD COLUMN c INT /*+ , LOCK=NONE */",
			"ALTER TABLE t ADD COLUMN c INT /*+ , LOCK=NONE */"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stripAlgorithmLockClauses(tt.in); got != tt.want {
				t.Errorf("stripAlgorithmLockClauses(%q)\n got  %q\n want %q", tt.in, got, tt.want)
			}
		})
	}
}

// End-to-end (issue #68): the suggested DDL and the gh-ost/pt-osc --alter spec keep the
// user's comment text.
func TestOptimizedDDLAndAlterSpec_KeepLiteralText(t *testing.T) {
	sql := "ALTER TABLE test ADD COLUMN c INT COMMENT 'x, lock none'"
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	input := ddlInput(parsed.DDLOp, mysql.ServerVersion{Major: 8, Minor: 0, Patch: 35}, 1<<20, topology.Standalone)
	input.Parsed = parsed
	r := Analyze(input)
	if want := "ALTER TABLE test ADD COLUMN c INT COMMENT 'x, lock none', ALGORITHM=INSTANT;"; r.OptimizedDDL != want {
		t.Errorf("OptimizedDDL = %q, want %q", r.OptimizedDDL, want)
	}
	if got := extractAlterSpec(sql); got != "ADD COLUMN c INT COMMENT 'x, lock none'" {
		t.Errorf("extractAlterSpec = %q", got)
	}
}

// A hint inside a versioned comment cannot be stripped from the gh-ost / pt-osc --alter
// spec: no command is generated and the user is told why (review of #68).
func TestVersionedHint_NoOnlineToolCommand(t *testing.T) {
	sql := "ALTER TABLE test MODIFY COLUMN existing_col TEXT /*!80000 , ALGORITHM=COPY */"
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Skipf("parser does not accept versioned comments here: %v", err)
	}
	input := ddlInput(parsed.DDLOp, mysql.ServerVersion{Major: 8, Minor: 0, Patch: 35}, 2<<30, topology.Standalone)
	input.Parsed = parsed
	r := Analyze(input)
	if r.Method != ExecGhost {
		t.Fatalf("Method = %s, want %s (large COPY)", r.Method, ExecGhost)
	}
	if r.ExecutionCommand != "" || r.AlternativeExecutionCommand != "" {
		t.Errorf("commands generated despite a hint in a versioned comment:\n%s\n%s", r.ExecutionCommand, r.AlternativeExecutionCommand)
	}
	if !hasWarning(r, "versioned comment") {
		t.Errorf("Warnings = %v, want the versioned-comment explanation", r.Warnings)
	}
}
