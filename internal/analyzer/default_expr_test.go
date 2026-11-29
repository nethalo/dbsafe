package analyzer

// default_expr_test.go covers ADD COLUMN with an expression default (issue #59).
//
// MySQL cannot add a column whose DEFAULT is a parenthesized expression with
// ALGORITHM=INSTANT or INPLACE (ER_ALTER_OPERATION_NOT_SUPPORTED, error 1845);
// only COPY works, rewriting every row with writes blocked. Verified on MySQL
// 8.0.28, 8.0.46 and 8.4.13; see also https://bugs.mysql.com/bug.php?id=112153.
//
// These tests go through parser.Parse so that a field dropped between the
// parser and the analyzer is caught, not just the analyzer branch in isolation.

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

func analyzeSQL(t *testing.T, sql string, v mysql.ServerVersion, size int64) *Result {
	t.Helper()
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q) error: %v", sql, err)
	}
	input := ddlInput(parsed.DDLOp, v, size, topology.Standalone)
	input.Parsed = parsed
	return Analyze(input)
}

func hasWarning(r *Result, substr string) bool {
	for _, w := range r.Warnings {
		if strings.Contains(w, substr) {
			return true
		}
	}
	return false
}

func TestAddColumnDefaultExpr_IsCopy(t *testing.T) {
	stmts := []string{
		"Alter table db.test add column test json default (json_object());",
		"ALTER TABLE test ADD COLUMN c VARCHAR(32) DEFAULT ('{}')",
		"ALTER TABLE test ADD COLUMN n INT DEFAULT (1)",
		"ALTER TABLE test ADD COLUMN j JSON DEFAULT (JSON_OBJECT()) FIRST",
		"ALTER TABLE test ADD COLUMN (x INT, j JSON DEFAULT (JSON_OBJECT()))",
	}
	versions := map[string]mysql.ServerVersion{"8.0.20": v8_0_20, "8.0.35": v8_0_35, "8.4.0": v8_4_0}

	for _, sql := range stmts {
		for vname, v := range versions {
			t.Run(vname+"/"+sql, func(t *testing.T) {
				r := analyzeSQL(t, sql, v, 1<<20)
				c := r.Classification
				if c.Algorithm != AlgoCopy || c.Lock != LockShared || !c.RebuildsTable {
					t.Fatalf("Classification = %s/%s/rebuild=%v, want COPY/SHARED/rebuild=true", c.Algorithm, c.Lock, c.RebuildsTable)
				}
				if r.Risk == RiskSafe {
					t.Errorf("Risk = SAFE, want CAUTION or DANGEROUS for a blocking table copy")
				}
				if r.OptimizedDDL != "" {
					t.Errorf("OptimizedDDL = %q, want empty (no INSTANT/INPLACE hint is valid)", r.OptimizedDDL)
				}
				if strings.Contains(r.Recommendation, "INSTANT") {
					t.Errorf("Recommendation still mentions INSTANT: %q", r.Recommendation)
				}
				if !hasWarning(r, "expression default") {
					t.Errorf("Warnings = %v, want one explaining the expression default", r.Warnings)
				}
			})
		}
	}
}

// A large table must be routed to an online schema change tool, like any COPY.
func TestAddColumnDefaultExpr_LargeTableUsesOnlineTool(t *testing.T) {
	r := analyzeSQL(t, "ALTER TABLE test ADD COLUMN j JSON DEFAULT (JSON_OBJECT())", v8_0_35, 2<<30)
	if r.Risk != RiskDangerous {
		t.Errorf("Risk = %s, want DANGEROUS", r.Risk)
	}
	if r.Method != ExecGhost {
		t.Errorf("Method = %s, want %s", r.Method, ExecGhost)
	}
}

// An explicit ALGORITHM=INSTANT/INPLACE request must be flagged: MySQL rejects it.
func TestAddColumnDefaultExpr_RequestedAlgorithmRejected(t *testing.T) {
	for _, algo := range []string{"INSTANT", "INPLACE"} {
		r := analyzeSQL(t, "ALTER TABLE test ADD COLUMN j JSON DEFAULT (JSON_OBJECT()), ALGORITHM="+algo, v8_0_35, 1<<20)
		if r.Classification.Algorithm != AlgoCopy {
			t.Errorf("ALGORITHM=%s: Algorithm = %s, want COPY", algo, r.Classification.Algorithm)
		}
		if !hasWarning(r, "Requested ALGORITHM="+algo+" is not supported") {
			t.Errorf("ALGORITHM=%s: Warnings = %v, want rejection warning", algo, r.Warnings)
		}
	}
}

// In a compound ALTER the expression default forces COPY, so the whole statement (and
// every sub-operation in the breakdown) is COPY.
func TestAddColumnDefaultExpr_MultipleOps(t *testing.T) {
	r := analyzeSQL(t, "ALTER TABLE test ADD COLUMN x INT, ADD COLUMN j JSON DEFAULT (JSON_OBJECT())", v8_0_35, 1<<20)
	if r.Classification.Algorithm != AlgoCopy || r.Classification.Lock != LockShared || !r.Classification.RebuildsTable {
		t.Fatalf("combined = %s/%s/rebuild=%v, want COPY/SHARED/rebuild=true",
			r.Classification.Algorithm, r.Classification.Lock, r.Classification.RebuildsTable)
	}
	if len(r.SubOpResults) != 2 {
		t.Fatalf("SubOpResults len = %d, want 2", len(r.SubOpResults))
	}
	if got := r.SubOpResults[0].Classification.Algorithm; got != AlgoCopy {
		t.Errorf("SubOpResults[0] (ADD x INT) = %s, want COPY (the statement copies)", got)
	}
	if got := r.SubOpResults[1].Classification.Algorithm; got != AlgoCopy {
		t.Errorf("SubOpResults[1] (ADD j ... DEFAULT (expr)) = %s, want COPY", got)
	}
	if !hasWarning(r, "expression default") {
		t.Errorf("Warnings = %v, want one explaining the expression default", r.Warnings)
	}
}

// Controls: defaults MySQL adds instantly must stay INSTANT.
func TestAddColumnLiteralDefault_StaysInstant(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN n INT DEFAULT 0",
		"ALTER TABLE test ADD COLUMN s VARCHAR(10) DEFAULT 'x'",
		"ALTER TABLE test ADD COLUMN n INT NULL DEFAULT NULL",
		"ALTER TABLE test ADD COLUMN ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
		"ALTER TABLE test ADD COLUMN dt DATETIME DEFAULT NOW()",
	} {
		r := analyzeSQL(t, sql, v8_0_35, 1<<20)
		if r.Classification.Algorithm != AlgoInstant {
			t.Errorf("%s: Algorithm = %s, want INSTANT", sql, r.Classification.Algorithm)
		}
		if hasWarning(r, "expression default") {
			t.Errorf("%s: unexpected expression-default warning: %v", sql, r.Warnings)
		}
	}
}
