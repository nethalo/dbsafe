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
		// When the VIRTUAL rule forced the COPY, every sub-operation shows COPY; when another
		// operation already forced it, sub-operations keep their own verdict (none INSTANT).
		forcedByRule := hasWarning(r, "VIRTUAL generated column")
		for i, sr := range r.SubOpResults {
			if (forcedByRule && sr.Classification.Algorithm != AlgoCopy) || sr.Classification.Algorithm == AlgoInstant {
				t.Errorf("%s: sub-op %d (%s) = %s inside a COPY statement (forced by the VIRTUAL rule: %v)", sql, i, sr.Op, sr.Classification.Algorithm, forcedByRule)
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

// Silent-failure review follow-ups.
func TestVirtualColumn_ReviewFollowUps(t *testing.T) {
	// An explicit ALGORITHM=INPLACE skips INSTANT: where the rules apply MySQL rejects it
	// (measured: ERROR 1846). dbsafe must say so, not "runs INPLACE".
	for _, tc := range []struct {
		sql        string
		v          mysql.ServerVersion
		hasVirtual bool
	}{
		{"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD COLUMN n INT, ALGORITHM=INPLACE", v8_0_35, false},
		{"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD COLUMN n INT, ALGORITHM=INPLACE", v8_4_0, false},
		{"ALTER TABLE tv DROP COLUMN age, ALGORITHM=INPLACE", v8_0_35, true},
		{"ALTER TABLE tv ADD COLUMN n INT FIRST, ALGORITHM=INPLACE", v8_0_35, true},
	} {
		r := Analyze(virtualInput(t, tc.sql, tc.v, tc.hasVirtual))
		if !hasWarning(r, "MySQL will reject") || hasWarning(r, "more expensive mode") {
			t.Errorf("%s on %s: warnings %v, want a rejection and no 'more expensive' advice", tc.sql, tc.v.String(), r.Warnings)
		}
		if r.Classification.Algorithm == AlgoInplace {
			t.Errorf("%s on %s: reported INPLACE, which MySQL rejects", tc.sql, tc.v.String())
		}
	}
	// Not affected: 8.4 with a virtual table, and statements outside the rules.
	r := Analyze(virtualInput(t, "ALTER TABLE tv DROP COLUMN age, ALGORITHM=INPLACE", v8_4_0, true))
	if r.Classification.Algorithm != AlgoInplace || hasWarning(r, "MySQL will reject") {
		t.Errorf("8.4: %s warnings %v", r.Classification.Algorithm, r.Warnings)
	}

	// Not proven safe next to a virtual ADD/DROP: unknown or unique index drop, functional
	// index, partitioned table, positional virtual add with another action.
	in := virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP INDEX uq", v8_0_35, false)
	in.Meta.Indexes = append(in.Meta.Indexes, mysql.IndexInfo{Name: "uq", Columns: []string{"x"}, NonUnique: false})
	if c := Analyze(in).Classification; c.Algorithm != AlgoCopy {
		t.Errorf("DROP of a UNIQUE index: %s, want COPY", c.Algorithm)
	}
	for _, sql := range []string{
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, DROP CHECK c1",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX fx ((age*2))",
		"ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL FIRST, ADD INDEX ix (name)",
	} {
		checkVirtual(t, sql, v8_4_0, false, vCopy)
	}
	in = virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX ix (name)", v8_4_0, false)
	in.Meta.CreateTable += "\n/*!50100 PARTITION BY HASH (`id`) PARTITIONS 4 */"
	if c := Analyze(in).Classification; c.Algorithm != AlgoCopy {
		t.Errorf("partitioned table: %s, want COPY", c.Algorithm)
	}

	// The warning uses words, not internal operation names.
	r = Analyze(virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, MODIFY COLUMN name VARCHAR(200)", v8_0_35, false))
	if hasWarning(r, "MODIFY_COLUMN") || !hasWarning(r, "MODIFY COLUMN") {
		t.Errorf("Warnings = %v, want readable operation names", r.Warnings)
	}
}

// PR review, measured on 8.0.28, 8.0.46, 8.4.13: an index on a VIRTUAL column added by the
// same statement is built INPLACE but with writes blocked (LOCK=NONE rejected, 1846); with a
// VIRTUAL column drop in the same statement it is COPY.
func TestVirtualColumn_IndexOnNewVirtualColumn(t *testing.T) {
	for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
		r := Analyze(virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX iv (v2)", v, false))
		if c := r.Classification; c.Algorithm != AlgoInplace || c.Lock != LockShared || c.RebuildsTable {
			t.Errorf("%s: %s/%s/rebuild=%v, want INPLACE/SHARED/no rebuild", v.String(), c.Algorithm, c.Lock, c.RebuildsTable)
		}
		if !hasWarning(r, "writes are blocked") {
			t.Errorf("%s: Warnings = %v, want the lock explanation", v.String(), r.Warnings)
		}
		r = Analyze(virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX iv (v2), LOCK=NONE", v, false))
		if !hasWarning(r, "LOCK=NONE is not supported") {
			t.Errorf("%s: LOCK=NONE must be flagged as rejected: %v", v.String(), r.Warnings)
		}
		checkVirtual(t, "ALTER TABLE tv DROP COLUMN g, ADD COLUMN v2 INT AS (age*2) VIRTUAL, ADD INDEX iv (v2)", v, true, vCopy)
		// The indexed VIRTUAL column is not the first of an ADD COLUMN (...) list.
		r = Analyze(virtualInput(t, "ALTER TABLE tv ADD COLUMN (v2 INT AS (age*2) VIRTUAL, v3 INT AS (age*3) VIRTUAL), ADD INDEX iv3 (v3)", v, false))
		if c := r.Classification; c.Algorithm != AlgoInplace || c.Lock != LockShared {
			t.Errorf("%s: list, index on 2nd virtual column: %s/%s, want INPLACE/SHARED", v.String(), c.Algorithm, c.Lock)
		}
		checkVirtual(t, "ALTER TABLE tv DROP COLUMN g, ADD COLUMN (v2 INT AS (age*2) VIRTUAL, v3 INT AS (age*3) VIRTUAL), ADD INDEX iv3 (v3)", v, true, vCopy)
		// An index on an existing VIRTUAL column is online (measured).
		r = Analyze(virtualInput(t, "ALTER TABLE tv ADD INDEX ig (g)", v, true))
		if r.Classification.Lock != LockNone {
			t.Errorf("%s: index on existing virtual column: lock %s, want NONE", v.String(), r.Classification.Lock)
		}
	}
	// A single virtual ADD on a partitioned table stays INSTANT (measured).
	in := virtualInput(t, "ALTER TABLE tv ADD COLUMN v2 INT AS (age*2) VIRTUAL", v8_0_35, false)
	in.Meta.CreateTable += "\n/*!50100 PARTITION BY HASH (`id`) PARTITIONS 2 */"
	if c := Analyze(in).Classification; c.Algorithm != AlgoInstant {
		t.Errorf("partitioned single virtual add: %s, want INSTANT", c.Algorithm)
	}
}
