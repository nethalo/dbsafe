package analyzer

// column_reorder_test.go covers issue #65: moving a column with MODIFY/CHANGE ... FIRST/AFTER
// is never INSTANT and always rebuilds the table, even when the type change itself would be
// cheap (same type, VARCHAR extension, ENUM append, rename). Verified on MySQL 8.0.28, 8.0.29, 8.0.46
// and 8.4.13 by comparing the InnoDB TABLE_ID before and after each ALTER.

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

func reorderInput(t *testing.T, sql string, v mysql.ServerVersion) Input {
	t.Helper()
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	cs, ci, bin := "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_bin"
	return Input{
		Parsed: parsed,
		Meta: &mysql.TableMetadata{
			Database: "testdb", Table: "tq", Engine: "InnoDB",
			DataLength: 1 << 20, RowCount: 1000, AvgRowLength: 100,
			CreateTable: "CREATE TABLE `tq` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `nm` char(20) COLLATE utf8mb4_bin DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
			Columns: []mysql.ColumnInfo{
				{Name: "id", Type: "int", Position: 1, IsAutoIncrement: true},
				{Name: "a", Type: "int", Nullable: true, Position: 2},
				{Name: "c", Type: "varchar(50)", Nullable: true, Position: 3, CharacterSet: &cs, Collation: &ci},
				{Name: "e", Type: "enum('x','y')", Nullable: true, Position: 4, CharacterSet: &cs, Collation: &ci},
				{Name: "nm", Type: "char(20)", Nullable: true, Position: 8, CharacterSet: &cs, Collation: &bin},
				{Name: "st", Type: "enum('in progress','done')", Nullable: true, Position: 9, CharacterSet: &cs, Collation: &ci},
				{Name: "d", Type: "decimal(10,2)", Nullable: true, Position: 5},
				{Name: "g", Type: "int", Nullable: true, Position: 6, IsVirtualGenerated: true},
				{Name: "s", Type: "int", Nullable: true, Position: 7, IsStoredGenerated: true},
			},
		},
		Version: v,
		Topo:    &topology.Info{Type: topology.Standalone},
	}
}

// Every case was measured on MySQL 8.0.28, 8.0.46 and 8.4.13 except where noted.
func TestColumnReorder_ByKind(t *testing.T) {
	type want struct {
		algo    Algorithm
		lock    LockLevel
		rebuild bool
	}
	inplace := want{AlgoInplace, LockNone, true}
	copyW := want{AlgoCopy, LockShared, true}
	tests := []struct {
		sql string
		w   want
	}{
		// Regular column, same type: INPLACE, no lock, rebuild (was reported as COPY).
		{"ALTER TABLE tq MODIFY COLUMN a INT AFTER c", inplace},
		{"alter table tq modify column `a` int   after `c`", inplace},
		{"ALTER TABLE tq MODIFY COLUMN d DECIMAL(10,2) FIRST", inplace},
		{"ALTER TABLE tq MODIFY COLUMN e ENUM('x','y') AFTER id", inplace},
		{"ALTER TABLE tq MODIFY COLUMN a INT NOT NULL AFTER c", inplace},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) AFTER id", inplace},
		{"ALTER TABLE tq CHANGE COLUMN a a INT AFTER c", inplace},
		{"ALTER TABLE tq CHANGE COLUMN a a2 INT FIRST", inplace},
		// Cheap type changes still rebuild once the column moves.
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(60) AFTER id", inplace},
		{"ALTER TABLE tq MODIFY COLUMN e ENUM('x','y','z') AFTER id", inplace},
		{"ALTER TABLE tq MODIFY COLUMN e ENUM('x','y','z') FIRST", inplace},
		{"ALTER TABLE tq CHANGE COLUMN c c2 VARCHAR(50) AFTER id", inplace},
		{"alter table tq\n  change column `c` `c2` varchar(50)   after `id`", inplace},
		// Real type or charset changes: COPY.
		{"ALTER TABLE tq MODIFY COLUMN a BIGINT AFTER c", copyW},
		{"ALTER TABLE tq MODIFY COLUMN c TEXT AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) CHARACTER SET latin1 AFTER id", copyW},
		{"ALTER TABLE tq CHANGE COLUMN c c VARCHAR(50) CHARACTER SET latin1 AFTER id", copyW},
		// Repeating the same charset/collation, or the existing AUTO_INCREMENT, is not a change.
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) COLLATE utf8mb4_0900_ai_ci AFTER id", inplace},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci AFTER id", inplace},
		{"ALTER TABLE tq MODIFY COLUMN id INT NOT NULL AUTO_INCREMENT AFTER a", inplace},
		// A collation change is COPY on an indexed column (measured) and INPLACE on a
		// non-indexed one; dbsafe reports COPY for both (safe side).
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) COLLATE utf8mb4_bin AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(60) COLLATE utf8mb4_bin AFTER id", copyW},
		{"ALTER TABLE tq CHANGE COLUMN c c VARCHAR(50) COLLATE utf8mb4_bin FIRST", copyW},
		// No COLLATE: the column takes the table default. nm is utf8mb4_bin in a
		// utf8mb4_0900_ai_ci table, so its collation changes (measured: COPY).
		{"ALTER TABLE tq MODIFY COLUMN nm CHAR(20) AFTER id", copyW},
		// A charset without a collation picks the charset's default collation: not provable.
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) CHARACTER SET utf8mb4 AFTER id", copyW},
		// ENUM values that differ only by a space are different values (measured: COPY).
		{"ALTER TABLE tq MODIFY COLUMN st ENUM('inprogress','done') AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN st ENUM('in progress','done') AFTER id", inplace},
		{"ALTER TABLE tq CHANGE COLUMN st st ENUM('inprogress','done') AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN st ENUM('inprogress','done') NOT NULL AFTER id", copyW},
		{"ALTER TABLE tq CHANGE COLUMN st st ENUM('inprogress','done') AFTER id, ADD INDEX ix (a)", copyW},
		// BINARY switches to the charset's binary collation without naming it: not provable.
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) BINARY AFTER id", copyW},
		{"ALTER TABLE tq CHANGE COLUMN c c VARCHAR(50) BINARY FIRST", copyW},
		// The same ALTER changes the table default charset: the moved column may follow it.
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) AFTER id, DEFAULT CHARSET=latin1", copyW},
		// ... also when it is grouped with other table options (one TableOptions group).
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) AFTER id, ENGINE=InnoDB DEFAULT CHARSET=latin1", copyW},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) AFTER id, ROW_FORMAT=DYNAMIC COLLATE=utf8mb4_bin", copyW},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) AFTER id, AUTO_INCREMENT=10 CHARACTER SET latin1", copyW},
		// Adding or removing AUTO_INCREMENT: not provable (safe side).
		{"ALTER TABLE tq MODIFY COLUMN a INT AUTO_INCREMENT AFTER c", copyW},
		{"ALTER TABLE tq CHANGE COLUMN a a INT NOT NULL AUTO_INCREMENT FIRST", copyW},
		{"ALTER TABLE tq MODIFY COLUMN id INT NOT NULL AFTER a", copyW},
		{"ALTER TABLE tq MODIFY COLUMN zz INT AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN g INT AFTER id", copyW}, // MySQL rejects (3106)
		// Generated columns: COPY (8.4 can be cheaper when the expression is unchanged).
		{"ALTER TABLE tq MODIFY COLUMN g INT AS (a+1) VIRTUAL AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN g BIGINT AS (a+1) VIRTUAL AFTER id", copyW},
		{"ALTER TABLE tq MODIFY COLUMN s INT AS (a+1) STORED FIRST", copyW},
		{"ALTER TABLE tq MODIFY COLUMN s INT AS (a+1) VIRTUAL FIRST", copyW},
		// Compound ALTERs.
		{"ALTER TABLE tq MODIFY COLUMN a INT AFTER c, ADD INDEX ix (a)", inplace},
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(60) AFTER id, ADD INDEX ix (a)", inplace},
		{"ALTER TABLE tq CHANGE COLUMN c c2 VARCHAR(50) AFTER id, ALTER COLUMN e SET DEFAULT 'x'", inplace},
		{"ALTER TABLE tq MODIFY COLUMN g INT AS (a+1) VIRTUAL AFTER id, ADD INDEX ix (a)", copyW},
		{"ALTER TABLE tq MODIFY COLUMN a BIGINT AFTER c, ADD INDEX ix (d)", copyW},
	}
	for _, tt := range tests {
		for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
			t.Run(v.String()+"/"+tt.sql, func(t *testing.T) {
				r := Analyze(reorderInput(t, tt.sql, v))
				c := r.Classification
				if c.Algorithm != tt.w.algo || c.Lock != tt.w.lock || c.RebuildsTable != tt.w.rebuild {
					t.Errorf("%s/%s/rebuild=%v, want %s/%s/rebuild=%v", c.Algorithm, c.Lock, c.RebuildsTable, tt.w.algo, tt.w.lock, tt.w.rebuild)
				}
				if strings.Contains(r.OptimizedDDL, "INSTANT") {
					t.Errorf("suggested DDL says INSTANT for a reorder: %q", r.OptimizedDDL)
				}
				for i, sr := range r.SubOpResults {
					if sr.Classification.Algorithm == AlgoInstant {
						t.Errorf("sub-op %d (%s) shown as INSTANT", i, sr.Op)
					}
				}
			})
		}
	}
}

// Without FIRST/AFTER the cheap paths are unchanged.
func TestColumnReorder_NoReorderUnchanged(t *testing.T) {
	r := Analyze(reorderInput(t, "ALTER TABLE tq MODIFY COLUMN e ENUM('x','y','z')", v8_0_35))
	if r.Classification.Algorithm != AlgoInstant || r.Classification.RebuildsTable {
		t.Errorf("ENUM append without reorder = %s/rebuild=%v, want INSTANT/rebuild=false",
			r.Classification.Algorithm, r.Classification.RebuildsTable)
	}
	r = Analyze(reorderInput(t, "ALTER TABLE tq CHANGE COLUMN c c2 VARCHAR(50)", v8_0_35))
	if r.Classification.RebuildsTable {
		t.Errorf("rename without reorder: RebuildsTable = true, want false")
	}
}

// Without table metadata nothing can be proven: a same-looking type stays COPY.
func TestColumnReorder_NoMetadata(t *testing.T) {
	in := reorderInput(t, "ALTER TABLE tq MODIFY COLUMN a INT AFTER c", v8_0_35)
	in.Meta.Columns = nil
	if c := Analyze(in).Classification; c.Algorithm != AlgoCopy || !c.RebuildsTable {
		t.Errorf("no metadata: %s/rebuild=%v, want COPY/rebuild=true", c.Algorithm, c.RebuildsTable)
	}
}

// Without the table's default collation (no CREATE TABLE text), a text column whose
// definition omits COLLATE cannot be proven unchanged: COPY. A number column is unaffected.
func TestColumnReorder_NoTableCollation(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want Algorithm
	}{
		{"ALTER TABLE tq MODIFY COLUMN c VARCHAR(50) AFTER id", AlgoCopy},
		{"ALTER TABLE tq MODIFY COLUMN e ENUM('x','y','z') AFTER id", AlgoCopy},
		{"ALTER TABLE tq MODIFY COLUMN a INT AFTER c", AlgoInplace},
	} {
		in := reorderInput(t, tc.sql, v8_0_35)
		in.Meta.CreateTable = ""
		if got := Analyze(in).Classification.Algorithm; got != tc.want {
			t.Errorf("%s: %s, want %s", tc.sql, got, tc.want)
		}
	}
}

func TestTableDefaultCollation(t *testing.T) {
	for _, tc := range []struct{ create, want string }{
		{"CREATE TABLE `t` (\n  `a` varchar(5) COLLATE utf8mb4_bin\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"},
		{"CREATE TABLE `t` (\n  `a` int\n) ENGINE=InnoDB DEFAULT CHARSET=latin1", ""},
		{"CREATE TABLE `t` (\n  `a` varchar(5) COLLATE utf8mb4_bin\n) ENGINE=InnoDB", ""},
		// A column comment that contains "COLLATE=" must not be taken for the table option.
		{"CREATE TABLE `t` (\n  `x` varchar(10) COMMENT 'COLLATE=utf8mb4_bin'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"},
		{"CREATE TABLE `t` (\n  `x` varchar(10) COMMENT 'COLLATE=utf8mb4_bin'\n) ENGINE=InnoDB DEFAULT CHARSET=latin1", ""},
		// A table COMMENT (or partition text) containing "COLLATE=" is not the table option.
		{"CREATE TABLE `t` (\n  `x` int\n) ENGINE=InnoDB DEFAULT CHARSET=latin1 COMMENT='COLLATE=utf8mb4_bin'", ""},
		{"CREATE TABLE `t` (\n  `x` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='COLLATE=utf8mb4_bin'", "utf8mb4_0900_ai_ci"},
		{"CREATE TABLE `t` (\n  `x` int\n) ENGINE=InnoDB DEFAULT CHARSET=latin1\n/*!50100 PARTITION BY HASH (`x`) (PARTITION p0 COMMENT = 'COLLATE=utf8mb4_bin') */", ""},
		{"", ""},
	} {
		if got := tableDefaultCollation(tc.create); got != tc.want {
			t.Errorf("tableDefaultCollation(%q) = %q, want %q", tc.create, got, tc.want)
		}
	}
}

func TestNormalizeColumnType(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"INT", "int"},
		{"decimal(10, 2)", "decimal(10,2)"},
		{"enum('in progress', 'done')", "enum('in progress','done')"},
		{"ENUM('A b','it''s x')", "enum('a b','it''s x')"},
	} {
		if got := normalizeColumnType(tc.in); got != tc.want {
			t.Errorf("normalizeColumnType(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	if normalizeColumnType("enum('in progress')") == normalizeColumnType("enum('inprogress')") {
		t.Error("ENUM values that differ by a space must not compare equal")
	}
}

// A user's ALGORITHM=INSTANT on a reorder must be flagged: MySQL rejects it (1845).
func TestColumnReorder_RequestedInstantRejected(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE tq MODIFY COLUMN e ENUM('x','y','z') FIRST, ALGORITHM=INSTANT",
		"ALTER TABLE tq MODIFY COLUMN a INT AFTER c, ALGORITHM=INSTANT",
	} {
		r := Analyze(reorderInput(t, sql, v8_0_35))
		if !hasWarning(r, "Requested ALGORITHM=INSTANT is not supported") {
			t.Errorf("%s: Warnings = %v, want the INSTANT rejection warning", sql, r.Warnings)
		}
	}
}

// The CHANGE COLUMN type check no longer treats ENUM values that differ by a space as equal
// (with or without a reorder).
func TestChangeColumn_EnumSpaceIsTypeChange(t *testing.T) {
	r := Analyze(reorderInput(t, "ALTER TABLE tq CHANGE COLUMN st st ENUM('inprogress','done')", v8_0_35))
	if r.Classification.Algorithm != AlgoCopy {
		t.Errorf("CHANGE st ENUM('inprogress',...) = %s, want COPY", r.Classification.Algorithm)
	}
}
