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
		{"ALTER TABLE test ADD COLUMN n INT, RENAME INDEX idx_x TO idx_y", AlgoInplace, true},
		// One ADD COLUMN (...) with several columns: a regular column anywhere in the list
		// rebuilds. (MySQL actually needs COPY when virtual and regular columns are mixed
		// with another action; that algorithm gap is #73.)
		{"ALTER TABLE test ADD COLUMN (v INT AS (id*2) VIRTUAL, n INT), ADD INDEX ix2 (id)", AlgoInplace, true},
		{"ALTER TABLE test ADD COLUMN (n INT, v INT AS (id*2) VIRTUAL), ADD INDEX ix2 (id)", AlgoInplace, true},
		{"alter table test add column (`v` int as (id*2) virtual, `v3` int as (id*3) virtual), add index ix2 (id)", AlgoInplace, false},
		// A STORED generated column anywhere in the list copies the table.
		{"ALTER TABLE test ADD COLUMN (v INT AS (id*2) VIRTUAL, s INT AS (id*3) STORED), ADD INDEX ix2 (id)", AlgoCopy, true},
		{"ALTER TABLE test ADD COLUMN (v INT AS (id*2) VIRTUAL, s INT AS (id*3) STORED)", AlgoCopy, true},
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

// A COPY statement always rebuilds (ADD FOREIGN KEY with foreign_key_checks=ON used to
// report no rebuild).
func TestCompound_CopyAlwaysRebuilds(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD CONSTRAINT fk1 FOREIGN KEY (id) REFERENCES p(id)",
		"ALTER TABLE test ADD COLUMN n INT, ADD CONSTRAINT fk1 FOREIGN KEY (id) REFERENCES p(id)",
	} {
		r := Analyze(compoundInput(t, sql, v8_0_35))
		if r.Classification.Algorithm != AlgoCopy || !r.Classification.RebuildsTable {
			t.Errorf("%s: %s/rebuild=%v, want COPY/rebuild=true", sql, r.Classification.Algorithm, r.Classification.RebuildsTable)
		}
	}
}

// Stronger classifications are not lowered by the fallback rule.
func TestCompoundInstantFallback_DoesNotLowerCopy(t *testing.T) {
	r := Analyze(compoundInput(t, "ALTER TABLE test ADD COLUMN n INT, ADD COLUMN j JSON DEFAULT (JSON_OBJECT()), ADD INDEX ix2 (id)", v8_0_35))
	if r.Classification.Algorithm != AlgoCopy || !r.Classification.RebuildsTable {
		t.Errorf("Classification = %s/rebuild=%v, want COPY/rebuild=true", r.Classification.Algorithm, r.Classification.RebuildsTable)
	}
}

// On 8.0.12-8.0.28 DROP COLUMN is not INSTANT, but dropping a VIRTUAL generated column
// stores nothing and does not rebuild (verified on 8.0.28), alone or in a compound ALTER.
func TestDropVirtualColumn_NoRebuildOn8028(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test DROP COLUMN g",
		"ALTER TABLE test DROP COLUMN g, ADD INDEX ix2 (id)",
	} {
		r := Analyze(compoundInput(t, sql, v8_0_28))
		if r.Classification.RebuildsTable {
			t.Errorf("%s: RebuildsTable = true, want false (%s)", sql, r.Classification.Algorithm)
		}
	}
	r := Analyze(compoundInput(t, "ALTER TABLE test DROP COLUMN existing_col", v8_0_28))
	if !r.Classification.RebuildsTable {
		t.Error("regular DROP COLUMN on 8.0.28: RebuildsTable = false, want true")
	}
}

// The "Sub-ops" breakdown must not contradict the combined verdict: when the statement is
// not INSTANT no sub-operation is shown as INSTANT; under COPY an INSTANT sub-operation is
// shown as COPY + rebuild.
func TestCompound_SubOpsMatchCombined(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN n INT, ADD INDEX ix2 (id)",
		"ALTER TABLE test ALTER COLUMN existing_col SET DEFAULT 'x', ADD INDEX ix2 (id)",
		"ALTER TABLE test ADD COLUMN v INT AS (id*2) VIRTUAL, DROP INDEX idx_x",
		"ALTER TABLE test ADD COLUMN n INT, ADD CONSTRAINT fk1 FOREIGN KEY (id) REFERENCES p(id)",
		"ALTER TABLE test ADD COLUMN x INT, ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
		"ALTER TABLE test ALTER COLUMN existing_col SET DEFAULT 'x', ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
	} {
		for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
			t.Run(v.String()+"/"+sql, func(t *testing.T) {
				r := Analyze(compoundInput(t, sql, v))
				combined := r.Classification
				if combined.Algorithm == AlgoInstant {
					t.Fatalf("combined is INSTANT; this case must not be")
				}
				for i, sr := range r.SubOpResults {
					if c := sr.Classification; c.Algorithm == AlgoInstant {
						t.Errorf("sub-op %d (%s) shown as INSTANT inside a %s statement", i, sr.Op, combined.Algorithm)
					}
				}
			})
		}
	}
	// Under COPY, the INSTANT ADD COLUMN is shown as COPY + rebuild; the sub-operation that
	// forces COPY keeps its own verdict.
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN n INT, ADD CONSTRAINT fk1 FOREIGN KEY (id) REFERENCES p(id)",
		"ALTER TABLE test ADD COLUMN x INT, ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
	} {
		r := Analyze(compoundInput(t, sql, v8_0_35))
		if c := r.SubOpResults[0].Classification; c.Algorithm != AlgoCopy || !c.RebuildsTable || c.Lock != r.Classification.Lock {
			t.Errorf("%s: ADD COLUMN sub-op = %s/%s/rebuild=%v, want COPY/%s/rebuild=true", sql, c.Algorithm, c.Lock, c.RebuildsTable, r.Classification.Lock)
		}
		if c := r.SubOpResults[1].Classification; c.Algorithm != AlgoCopy {
			t.Errorf("%s: forcing sub-op = %s, want COPY", sql, c.Algorithm)
		}
	}
	// A non-rebuilding INSTANT op lowered to INPLACE keeps RebuildsTable=false.
	r := Analyze(compoundInput(t, "ALTER TABLE test ALTER COLUMN existing_col SET DEFAULT 'x', ADD INDEX ix2 (id)", v8_0_35))
	if c := r.SubOpResults[0].Classification; c.Algorithm != AlgoInplace || c.RebuildsTable || c.Lock != LockNone {
		t.Errorf("SET DEFAULT sub-op = %s/%s/rebuild=%v, want INPLACE/NONE/rebuild=false", c.Algorithm, c.Lock, c.RebuildsTable)
	}
	if r.Classification.RebuildsTable {
		t.Errorf("combined rebuild = true, want false")
	}
}
