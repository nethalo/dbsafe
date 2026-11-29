package analyzer

// rename_column_test.go covers issue #71: ALTER TABLE ... RENAME COLUMN a TO b.
// Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (InnoDB TABLE_ID): INSTANT, no rebuild,
// also for an indexed column or one that has its own FOREIGN KEY. A column that another
// table's FOREIGN KEY references cannot be renamed INSTANT (ERROR 1846); it runs INPLACE
// without a rebuild. Next to a non-INSTANT operation it follows that operation.

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

var v8_0_27 = mysql.ServerVersion{Major: 8, Minor: 0, Patch: 27}

func renameInput(t *testing.T, sql string, v mysql.ServerVersion) Input {
	t.Helper()
	parsed, err := parser.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	return Input{
		Parsed: parsed,
		Meta: &mysql.TableMetadata{
			Database: "testdb", Table: "tr", Engine: "InnoDB",
			DataLength: 1 << 20, RowCount: 1000, AvgRowLength: 100,
			Columns: []mysql.ColumnInfo{
				{Name: "id", Type: "int", Position: 1, IsAutoIncrement: true},
				{Name: "a", Type: "int", Nullable: true, Position: 2},
				{Name: "c", Type: "int", Nullable: true, Position: 3},
				{Name: "ix", Type: "int", Nullable: true, Position: 4},
			},
			Indexes: []mysql.IndexInfo{{Name: "ix", Columns: []string{"ix"}}},
			InboundForeignKeys: []mysql.ForeignKeyInfo{
				{Name: "fk", Columns: []string{"pid"}, ReferencedTable: "tr", ReferencedCols: []string{"id"}, ChildTable: "tch"},
			},
		},
		Version: v,
		Topo:    &topology.Info{Type: topology.Standalone},
	}
}

func TestRenameColumn_Parse(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE tr RENAME COLUMN c TO c2",
		"alter table tr rename column `c` to `c2`",
	} {
		p, err := parser.Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		if p.DDLOp != parser.RenameColumn || p.OldColumnName != "c" || p.NewColumnName != "c2" || p.ColumnName != "c" {
			t.Errorf("%s: op=%s old=%q new=%q col=%q, want RENAME_COLUMN c c2 c", sql, p.DDLOp, p.OldColumnName, p.NewColumnName, p.ColumnName)
		}
	}
	p, err := parser.Parse("ALTER TABLE tr RENAME COLUMN c TO c2, ADD INDEX k2 (a)")
	if err != nil {
		t.Fatal(err)
	}
	if p.DDLOp != parser.MultipleOps || len(p.SubOperations) != 2 || p.SubOperations[0].Op != parser.RenameColumn ||
		p.SubOperations[0].OldColumnName != "c" || p.SubOperations[0].NewColumnName != "c2" {
		t.Errorf("compound: %+v", p.SubOperations)
	}
}

func TestRenameColumn_Classification(t *testing.T) {
	type want struct {
		algo    Algorithm
		rebuild bool
	}
	instant := want{AlgoInstant, false}
	inplace := want{AlgoInplace, false}
	tests := []struct {
		sql  string
		v    mysql.ServerVersion
		w    want
		risk RiskLevel
	}{
		{"ALTER TABLE tr RENAME COLUMN c TO c2", v8_0_28, instant, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN c TO c2", v8_0_35, instant, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN c TO c2", v8_4_0, instant, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN ix TO ix2", v8_0_35, instant, RiskSafe},
		// Before 8.0.28 RENAME COLUMN is not INSTANT (not measured; MySQL docs).
		{"ALTER TABLE tr RENAME COLUMN c TO c2", v8_0_27, inplace, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN c TO c2", v8_0_20, inplace, RiskSafe},
		// Referenced by another table's FOREIGN KEY: INSTANT rejected (1846), INPLACE.
		{"ALTER TABLE tr RENAME COLUMN id TO id2", v8_0_35, inplace, RiskSafe},
		{"alter table tr rename column `ID` to id2", v8_4_0, inplace, RiskSafe},
		// Compound.
		{"ALTER TABLE tr RENAME COLUMN c TO c2, ADD INDEX k2 (a)", v8_0_35, inplace, RiskSafe},
		{"ALTER TABLE tr ADD COLUMN n INT, RENAME COLUMN c TO c2", v8_0_35, instant, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN c TO c2, MODIFY COLUMN a BIGINT", v8_0_35, want{AlgoCopy, true}, ""},
		// Compound with the FK-referenced column: INPLACE, and the ADD COLUMN then rebuilds (#63).
		{"ALTER TABLE tr RENAME COLUMN id TO id2, ADD COLUMN n INT", v8_0_35, want{AlgoInplace, true}, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN c TO c2, ADD COLUMN n INT", v8_0_28, instant, RiskSafe},
		{"ALTER TABLE tr RENAME COLUMN id TO id2, ADD COLUMN n INT", v8_0_28, want{AlgoInplace, true}, RiskSafe},
		// CHANGE COLUMN used as a rename follows the same FOREIGN KEY rule (measured: 1846).
		{"ALTER TABLE tr CHANGE COLUMN id id2 INT", v8_0_35, inplace, ""},
		{"ALTER TABLE tr CHANGE COLUMN id id2 INT, ADD INDEX k2 (a)", v8_0_35, inplace, ""},
		{"ALTER TABLE tr CHANGE COLUMN c C INT", v8_0_35, instant, ""},
	}
	for _, tt := range tests {
		t.Run(tt.v.String()+"/"+tt.sql, func(t *testing.T) {
			r := Analyze(renameInput(t, tt.sql, tt.v))
			c := r.Classification
			if c.Algorithm != tt.w.algo || c.RebuildsTable != tt.w.rebuild {
				t.Errorf("%s/rebuild=%v, want %s/rebuild=%v", c.Algorithm, c.RebuildsTable, tt.w.algo, tt.w.rebuild)
			}
			if c.Algorithm != AlgoCopy && c.Lock != LockNone {
				t.Errorf("lock = %s, want NONE", c.Lock)
			}
			if tt.risk != "" && r.Risk != tt.risk {
				t.Errorf("risk = %s, want %s (warnings %v)", r.Risk, tt.risk, r.Warnings)
			}
			if hasWarning(r, "could not be fully parsed") {
				t.Errorf("unexpected parse warning: %v", r.Warnings)
			}
			for i, sr := range r.SubOpResults {
				if sr.Op == parser.OtherDDL {
					t.Errorf("sub-op %d is OTHER_DDL", i)
				}
			}
		})
	}
}

func TestRenameColumn_Validation(t *testing.T) {
	r := Analyze(renameInput(t, "ALTER TABLE tr RENAME COLUMN zz TO z2", v8_0_35))
	if r.Risk != RiskDangerous || !hasWarning(r, "does not exist") {
		t.Errorf("missing source column: risk=%s warnings=%v", r.Risk, r.Warnings)
	}
	for _, sql := range []string{"ALTER TABLE tr RENAME COLUMN c TO a", "ALTER TABLE tr RENAME COLUMN c TO A"} {
		r = Analyze(renameInput(t, sql, v8_0_35))
		if r.Risk != RiskDangerous || !hasWarning(r, "already exists") {
			t.Errorf("%s: target exists: risk=%s warnings=%v", sql, r.Risk, r.Warnings)
		}
	}
	// Renaming to a different case of the same name is not "already exists".
	r = Analyze(renameInput(t, "ALTER TABLE tr RENAME COLUMN c TO C", v8_0_35))
	if hasWarning(r, "already exists") || hasWarning(r, "does not exist") {
		t.Errorf("case-only rename: warnings=%v", r.Warnings)
	}
}

func TestRenameColumn_Rollback(t *testing.T) {
	r := Analyze(renameInput(t, "ALTER TABLE tr RENAME COLUMN c TO c2", v8_0_35))
	want := "ALTER TABLE `testdb`.`tr` RENAME COLUMN `c2` TO `c`;"
	if r.RollbackSQL != want {
		t.Errorf("RollbackSQL = %q, want %q", r.RollbackSQL, want)
	}
	if !strings.Contains(r.OptimizedDDL, "RENAME COLUMN") || !strings.Contains(r.OptimizedDDL, "ALGORITHM=INSTANT") {
		t.Errorf("OptimizedDDL = %q, want the rename with ALGORITHM=INSTANT", r.OptimizedDDL)
	}
	// Names are re-quoted with embedded backticks doubled.
	r = Analyze(renameInput(t, "ALTER TABLE tr RENAME COLUMN c TO `we``ird`", v8_0_35))
	if want := "ALTER TABLE `testdb`.`tr` RENAME COLUMN `we``ird` TO `c`;"; r.RollbackSQL != want {
		t.Errorf("RollbackSQL = %q, want %q", r.RollbackSQL, want)
	}
	// The FK-referenced column: the suggested DDL must not say INSTANT (MySQL rejects it).
	r = Analyze(renameInput(t, "ALTER TABLE tr RENAME COLUMN id TO id2", v8_0_35))
	if strings.Contains(r.OptimizedDDL, "INSTANT") {
		t.Errorf("OptimizedDDL = %q, must not suggest INSTANT", r.OptimizedDDL)
	}
}

func TestRenameColumn_IdempotentSP(t *testing.T) {
	p, err := parser.Parse("ALTER TABLE tr RENAME COLUMN c TO c2")
	if err != nil {
		t.Fatal(err)
	}
	sp, warn := GenerateIdempotentSP(p, "testdb", "tr")
	if warn != "" || !strings.Contains(sp, "COLUMN_NAME = 'c'") {
		t.Errorf("sp=%q warn=%q, want a check on the old column c", sp, warn)
	}
}

// A CHANGE COLUMN that only changes the letter case of the name is not "already exists".
func TestChangeColumn_CaseOnlyRenameNoFalseWarning(t *testing.T) {
	r := Analyze(renameInput(t, "ALTER TABLE tr CHANGE COLUMN c C INT", v8_0_35))
	if hasWarning(r, "already exists") || r.Risk == RiskDangerous {
		t.Errorf("case-only CHANGE: risk=%s warnings=%v", r.Risk, r.Warnings)
	}
}

// MySQL bug: INSTANT rename of an FK-referenced column + ADD COLUMN fails with a bogus 1146
// and leaves the change applied (measured on 8.0.28, 8.0.46, 8.4.13, also with CHANGE).
func TestRenameColumn_InstantFKBugWarning(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"ALTER TABLE tr RENAME COLUMN id TO id2, ADD COLUMN n INT, ALGORITHM=INSTANT", true},
		{"ALTER TABLE tr CHANGE COLUMN id id2 INT, ADD COLUMN n INT, ALGORITHM=INSTANT", true},
		{"ALTER TABLE tr RENAME COLUMN id TO id2, ADD COLUMN n INT", false},
		{"ALTER TABLE tr RENAME COLUMN id TO id2, ALTER COLUMN a SET DEFAULT 1, ALGORITHM=INSTANT", false},
		{"ALTER TABLE tr RENAME COLUMN c TO c2, ADD COLUMN n INT, ALGORITHM=INSTANT", false},
	} {
		r := Analyze(renameInput(t, tc.sql, v8_0_35))
		if got := hasWarning(r, "ERROR 1146"); got != tc.want {
			t.Errorf("%s: bug warning = %v, want %v (warnings %v)", tc.sql, got, tc.want, r.Warnings)
		}
		if tc.want && hasWarning(r, "MySQL will reject") {
			t.Errorf("%s: contradictory 'will reject' warning kept: %v", tc.sql, r.Warnings)
		}
	}
}

// gh-ost silently empties a column renamed with RENAME COLUMN: never recommend it then.
func TestRenameColumn_LargeTableUsesPtOSC(t *testing.T) {
	in := renameInput(t, "ALTER TABLE tr RENAME COLUMN c TO c2, MODIFY COLUMN a BIGINT", v8_0_35)
	in.Meta.InboundForeignKeys = nil
	in.Meta.DataLength = 5 << 30
	r := Analyze(in)
	if r.Classification.Algorithm != AlgoCopy {
		t.Fatalf("algorithm = %s, want COPY", r.Classification.Algorithm)
	}
	if r.Method != ExecPtOSC || r.AlternativeMethod == ExecGhost || strings.Contains(r.ExecutionCommand, "gh-ost") {
		t.Errorf("method = %s (alt %s), command %q; want pt-online-schema-change only", r.Method, r.AlternativeMethod, r.ExecutionCommand)
	}
	// The same statement written with CHANGE COLUMN may use gh-ost.
	in = renameInput(t, "ALTER TABLE tr CHANGE COLUMN c c2 INT, MODIFY COLUMN a BIGINT", v8_0_35)
	in.Meta.InboundForeignKeys = nil
	in.Meta.DataLength = 5 << 30
	if r := Analyze(in); r.Method != ExecGhost {
		t.Errorf("CHANGE COLUMN rename: method = %s, want gh-ost", r.Method)
	}
}
