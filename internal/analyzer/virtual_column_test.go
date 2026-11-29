package analyzer

// virtual_column_test.go covers issue #73. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13
// (InnoDB TABLE_ID, rows affected):
//   - rule A (8.0 only): on a table that already has a VIRTUAL generated column, a statement
//     that runs INPLACE and drops a regular column or adds one with FIRST/AFTER is rejected
//     INPLACE (ERROR 1846) and runs COPY. 8.4 is not affected;
//   - rule B (all versions): an ADD/DROP of a VIRTUAL column combined with anything other
//     than another virtual ADD/DROP, ADD INDEX (non-unique) or DROP INDEX cannot run INPLACE
//     ("INPLACE ADD or DROP of virtual columns cannot be combined with other ALTER TABLE
//     actions") and runs COPY. When every operation is INSTANT the statement stays INSTANT.

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

func virtualInput(t *testing.T, sql string, v mysql.ServerVersion, tableHasVirtual bool) Input {
	t.Helper()
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	cs, ci := "utf8mb4", "utf8mb4_0900_ai_ci"
	cols := []mysql.ColumnInfo{
		{Name: "id", Type: "int", Position: 1, IsAutoIncrement: true},
		{Name: "name", Type: "varchar(100)", Nullable: true, Position: 2, CharacterSet: &cs, Collation: &ci},
		{Name: "age", Type: "int", Nullable: true, Position: 3},
		{Name: "x", Type: "int", Nullable: true, Position: 4},
	}
	if tableHasVirtual {
		cols = append(cols, mysql.ColumnInfo{Name: "g", Type: "int", Nullable: true, Position: 5, IsVirtualGenerated: true})
	}
	return Input{
		Parsed: parsed,
		Meta: &mysql.TableMetadata{
			Database: "testdb", Table: "tv", Engine: "InnoDB",
			DataLength: 1 << 20, RowCount: 1000, AvgRowLength: 100,
			CreateTable: "CREATE TABLE `tv` (\n  `id` int NOT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
			Columns:     cols,
			Indexes:     []mysql.IndexInfo{{Name: "kx", Columns: []string{"x"}, NonUnique: true}},
		},
		Version: v,
		Topo:    &topology.Info{Type: topology.Standalone},
	}
}

type virtWant struct {
	algo    Algorithm
	rebuild bool
}

var (
	vCopy    = virtWant{AlgoCopy, true}
	vInplR   = virtWant{AlgoInplace, true}
	vInpl    = virtWant{AlgoInplace, false}
	vInstant = virtWant{AlgoInstant, false}
)

func checkVirtual(t *testing.T, sql string, v mysql.ServerVersion, hasVirtual bool, w virtWant) {
	t.Helper()
	r := Analyze(virtualInput(t, sql, v, hasVirtual))
	c := r.Classification
	if c.Algorithm != w.algo || c.RebuildsTable != w.rebuild {
		t.Errorf("%s on %s (table virtual=%v): %s/rebuild=%v, want %s/rebuild=%v",
			sql, v.String(), hasVirtual, c.Algorithm, c.RebuildsTable, w.algo, w.rebuild)
	}
	if w.algo == AlgoCopy {
		if c.Lock != LockShared {
			t.Errorf("%s: lock = %s, want SHARED", sql, c.Lock)
		}
		for i, sr := range r.SubOpResults {
			if sr.Classification.Algorithm == AlgoInstant {
				t.Errorf("%s: sub-op %d (%s) INSTANT inside a COPY statement", sql, i, sr.Op)
			}
		}
	}
}

// Rule A: the table already has a VIRTUAL column; 8.0 only.
func TestVirtualColumn_RuleA_TableWithVirtual(t *testing.T) {
	tests := []struct {
		sql             string
		v8028, v80, v84 virtWant
	}{
		{"ALTER TABLE tv DROP COLUMN age", vCopy, vInstant, vInstant},
		{"ALTER TABLE tv DROP COLUMN age, ADD INDEX ix (name)", vCopy, vCopy, vInplR},
		{"ALTER TABLE tv ADD COLUMN n INT FIRST", vCopy, vInstant, vInstant},
		{"ALTER TABLE tv ADD COLUMN n INT AFTER id, ADD INDEX ix (name)", vCopy, vCopy, vInplR},
		{"ALTER TABLE tv DROP COLUMN age, ALTER COLUMN x SET DEFAULT 3", vCopy, vInstant, vInstant},
		{"alter table tv drop column `AGE`", vCopy, vInstant, vInstant},
		// Not affected: trailing ADD COLUMN, nullability, FORCE.
		{"ALTER TABLE tv ADD COLUMN n INT, ADD INDEX ix (name)", vInplR, vInplR, vInplR},
		{"ALTER TABLE tv MODIFY COLUMN age INT NOT NULL", vInplR, vInplR, vInplR},
	}
	for _, tt := range tests {
		checkVirtual(t, tt.sql, v8_0_28, true, tt.v8028)
		checkVirtual(t, tt.sql, v8_0_35, true, tt.v80)
		checkVirtual(t, tt.sql, v8_4_0, true, tt.v84)
	}
	// Without a virtual column on the table nothing changes.
	checkVirtual(t, "ALTER TABLE tv DROP COLUMN age", v8_0_28, false, vInplR)
	checkVirtual(t, "ALTER TABLE tv DROP COLUMN age, ADD INDEX ix (name)", v8_0_35, false, vInplR)
	checkVirtual(t, "ALTER TABLE tv ADD COLUMN n INT FIRST", v8_0_28, false, vInplR)
}

// Rule B: the statement adds or drops a VIRTUAL column; every version.
func TestVirtualColumn_RuleB_StatementAddsOrDropsVirtual(t *testing.T) {
	copyAll := []string{
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, MODIFY COLUMN age INT NOT NULL",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, MODIFY COLUMN name VARCHAR(200)",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, FORCE",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, RENAME INDEX kx TO kx2",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD UNIQUE KEY u (id, x)",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ALTER COLUMN x SET DEFAULT 3, ADD INDEX ix (name)",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX ix (name), MODIFY COLUMN age INT NOT NULL",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, MODIFY COLUMN x INT AFTER id",
		"ALTER TABLE tv ADD COLUMN (v2 INT AS (age*2) VIRTUAL, n INT), ADD INDEX ix (name)",
		"ALTER TABLE tv ADD COLUMN (n INT, v2 INT AS (age*2) VIRTUAL), ADD INDEX ix (name)",
	}
	for _, sql := range copyAll {
		for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
			checkVirtual(t, sql, v, false, vCopy)
		}
	}
	inplace := []string{
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX ix (name)",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP INDEX kx",
		"ALTER TABLE tv ADD COLUMN (v2 INT AS (age*2) VIRTUAL, v3 INT AS (age*3) VIRTUAL), ADD INDEX ix (name)",
	}
	for _, sql := range inplace {
		for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
			checkVirtual(t, sql, v, false, vInpl)
		}
	}
	// All INSTANT: stays INSTANT.
	for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
		checkVirtual(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD COLUMN n INT", v, false, vInstant)
	}
	// DROP of a regular non-indexed column: INPLACE on 8.0.28 (→ COPY with the virtual add),
	// INSTANT later. An indexed column (x has kx) is not INSTANT, so COPY everywhere.
	checkVirtual(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP COLUMN age", v8_0_28, false, vCopy)
	checkVirtual(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP COLUMN age", v8_0_35, false, vInstant)
	checkVirtual(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP COLUMN age", v8_4_0, false, vInstant)
	checkVirtual(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP COLUMN x", v8_4_0, false, vCopy)
	// Dropping the table's own VIRTUAL column follows the same rule.
	for _, v := range []mysql.ServerVersion{v8_0_35, v8_4_0} {
		checkVirtual(t, "ALTER TABLE tv DROP COLUMN g, MODIFY COLUMN age INT NOT NULL", v, true, vCopy)
		checkVirtual(t, "ALTER TABLE tv DROP COLUMN g, ADD INDEX ix (name)", v, true, vInpl)
	}
}

// The verdict explains itself, and the suggested DDL does not propose an INPLACE that MySQL rejects.
func TestVirtualColumn_WarningAndSuggestedDDL(t *testing.T) {
	r := Analyze(virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, MODIFY COLUMN name VARCHAR(200)", v8_0_35, false))
	if !hasWarning(r, "VIRTUAL") {
		t.Errorf("Warnings = %v, want one explaining the VIRTUAL column rule", r.Warnings)
	}
	if r.OptimizedDDL != "" && (containsFold(r.OptimizedDDL, "ALGORITHM=INPLACE") || containsFold(r.OptimizedDDL, "ALGORITHM=INSTANT")) {
		t.Errorf("OptimizedDDL = %q, must not propose INPLACE/INSTANT", r.OptimizedDDL)
	}
	r = Analyze(virtualInput(t, "ALTER TABLE tv DROP COLUMN age, ADD INDEX ix (name)", v8_0_35, true))
	if !hasWarning(r, "VIRTUAL") {
		t.Errorf("rule A: Warnings = %v, want one explaining the VIRTUAL column rule", r.Warnings)
	}
}

func containsFold(s, sub string) bool {
	return strings.Contains(strings.ToUpper(s), strings.ToUpper(sub))
}
