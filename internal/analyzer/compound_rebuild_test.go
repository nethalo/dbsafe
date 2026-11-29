package analyzer

// compound_rebuild_test.go covers issue #63: INSTANT can only run when every operation in
// the ALTER supports it. When the statement as a whole runs INPLACE (because of an ADD
// INDEX, DROP INDEX, ...), an ADD COLUMN or DROP COLUMN of a regular column falls back to
// INPLACE with a table rebuild. Virtual generated columns, defaults, renames and ENUM
// appends do not rebuild. Verified on MySQL 8.0.28, 8.0.29, 8.0.46 and 8.4.13 by comparing
// the InnoDB TABLE_ID before and after each ALTER.

import (
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

func compoundInput(t *testing.T, sql string, v mysql.ServerVersion) Input {
	t.Helper()
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	input := ddlInput(parsed.DDLOp, v, 1<<20, topology.Standalone)
	input.Parsed = parsed
	input.Meta.Columns = append(input.Meta.Columns,
		mysql.ColumnInfo{Name: "g", Type: "int", Position: 3, IsVirtualGenerated: true},
		mysql.ColumnInfo{Name: "e", Type: "enum('x','y')", Position: 4},
	)
	return input
}

func TestCompoundInstantFallback_Rebuild(t *testing.T) {
	tests := []struct {
		sql         string
		wantAlgo    Algorithm
		wantRebuild bool
	}{
		// Regular ADD/DROP COLUMN next to a non-INSTANT operation: rebuild.
		{"ALTER TABLE test ADD COLUMN n INT, ADD INDEX ix2 (id)", AlgoInplace, true},
		{"ALTER TABLE test ADD COLUMN n INT, ADD COLUMN m INT, ADD INDEX ix2 (id)", AlgoInplace, true},
		{"ALTER TABLE test ADD COLUMN n INT, DROP INDEX idx_x", AlgoInplace, true},
		{"ALTER TABLE test DROP COLUMN existing_col, ADD INDEX ix2 (id)", AlgoInplace, true},
		{"ALTER TABLE test ADD COLUMN n INT, ALTER COLUMN existing_col SET DEFAULT 'x', ADD INDEX ix2 (id)", AlgoInplace, true},
		// INSTANT operations that do not rebuild when they fall back to INPLACE.
		{"ALTER TABLE test ADD COLUMN v INT AS (id*2) VIRTUAL, ADD INDEX ix2 (id)", AlgoInplace, false},
		{"ALTER TABLE test DROP COLUMN g, ADD INDEX ix2 (id)", AlgoInplace, false},
		{"ALTER TABLE test ALTER COLUMN existing_col SET DEFAULT 'x', ADD INDEX ix2 (id)", AlgoInplace, false},
		// All INSTANT: stays INSTANT, no rebuild.
		{"ALTER TABLE test ADD COLUMN n INT, ADD COLUMN m INT", AlgoInstant, false},
		{"ALTER TABLE test ADD COLUMN n INT, ALTER COLUMN existing_col SET DEFAULT 'x'", AlgoInstant, false},
	}
	for _, tt := range tests {
		for _, v := range []mysql.ServerVersion{v8_0_35, v8_4_0} {
			t.Run(v.String()+"/"+tt.sql, func(t *testing.T) {
				r := Analyze(compoundInput(t, tt.sql, v))
				c := r.Classification
				if c.Algorithm != tt.wantAlgo || c.RebuildsTable != tt.wantRebuild {
					t.Errorf("%s/rebuild=%v, want %s/rebuild=%v", c.Algorithm, c.RebuildsTable, tt.wantAlgo, tt.wantRebuild)
				}
			})
		}
	}
}

// The per-sub-operation results must show the fallback, so the "Sub-ops" line matches
// the combined verdict.
func TestCompoundInstantFallback_SubOpResults(t *testing.T) {
	r := Analyze(compoundInput(t, "ALTER TABLE test ADD COLUMN n INT, ADD INDEX ix2 (id)", v8_0_35))
	if len(r.SubOpResults) != 2 {
		t.Fatalf("SubOpResults len = %d, want 2", len(r.SubOpResults))
	}
	if c := r.SubOpResults[0].Classification; c.Algorithm != AlgoInplace || !c.RebuildsTable {
		t.Errorf("ADD COLUMN sub-op = %s/rebuild=%v, want INPLACE/rebuild=true", c.Algorithm, c.RebuildsTable)
	}
}

// Stronger classifications are not lowered by the fallback rule.
func TestCompoundInstantFallback_DoesNotLowerCopy(t *testing.T) {
	r := Analyze(compoundInput(t, "ALTER TABLE test ADD COLUMN n INT, ADD COLUMN j JSON DEFAULT (JSON_OBJECT()), ADD INDEX ix2 (id)", v8_0_35))
	if r.Classification.Algorithm != AlgoCopy || !r.Classification.RebuildsTable {
		t.Errorf("Classification = %s/rebuild=%v, want COPY/rebuild=true", r.Classification.Algorithm, r.Classification.RebuildsTable)
	}
}
