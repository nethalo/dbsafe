package analyzer

// column_position_test.go covers ADD COLUMN ... FIRST/AFTER (issue #61).
//
// On MySQL 8.0.12-8.0.28 INSTANT only supports trailing columns: a positional
// ADD COLUMN is rejected with ALGORITHM=INSTANT (error 1845) and runs INPLACE with
// a table rebuild, whether it is alone or part of a compound ALTER. From 8.0.29
// (and on 8.4) it is INSTANT in any position. Verified on 8.0.20, 8.0.28, 8.0.29
// and 8.4.13 by comparing the InnoDB TABLE_ID before and after each ALTER.

import (
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
)

var (
	v8_0_28 = mysql.ServerVersion{Major: 8, Minor: 0, Patch: 28}
	v8_0_29 = mysql.ServerVersion{Major: 8, Minor: 0, Patch: 29}
)

func TestAddColumnPosition_ByVersion(t *testing.T) {
	positional := []string{
		"ALTER TABLE test ADD COLUMN a2 INT AFTER id",
		"ALTER TABLE test ADD COLUMN a2 INT FIRST",
		"ALTER TABLE test ADD COLUMN a2 INT AFTER id, ADD COLUMN b INT",
		"ALTER TABLE test ADD COLUMN b INT, ADD COLUMN a2 INT FIRST",
		"ALTER TABLE test ADD COLUMN a2 INT AFTER id, ADD COLUMN a3 INT AFTER a2",
		"alter table test\n  add column `a2` int   after `id`,\n  add column b int",
	}
	trailing := []string{
		"ALTER TABLE test ADD COLUMN b INT",
		"ALTER TABLE test ADD COLUMN b INT, ADD COLUMN c INT",
	}
	type want struct {
		algo    Algorithm
		rebuild bool
	}
	inplaceRebuild := want{AlgoInplace, true}
	instant := want{AlgoInstant, false}
	versions := []struct {
		name       string
		v          mysql.ServerVersion
		positional want
	}{
		{"8.0.20", v8_0_20, inplaceRebuild},
		{"8.0.28", v8_0_28, inplaceRebuild},
		{"8.0.29", v8_0_29, instant},
		{"8.0.35", v8_0_35, instant},
		{"8.4.0", v8_4_0, instant},
	}

	check := func(t *testing.T, sql string, v mysql.ServerVersion, w want) {
		t.Helper()
		r := analyzeSQL(t, sql, v, 1<<20)
		c := r.Classification
		if c.Algorithm != w.algo || c.RebuildsTable != w.rebuild || c.Lock != LockNone {
			t.Errorf("%s/rebuild=%v/lock=%s, want %s/rebuild=%v/lock=NONE", c.Algorithm, c.RebuildsTable, c.Lock, w.algo, w.rebuild)
		}
		if w.algo != AlgoInstant {
			if strings.Contains(r.OptimizedDDL, "INSTANT") {
				t.Errorf("OptimizedDDL suggests INSTANT, which MySQL rejects: %q", r.OptimizedDDL)
			}
			if strings.Contains(r.Recommendation, "INSTANT") {
				t.Errorf("Recommendation mentions INSTANT: %q", r.Recommendation)
			}
		}
	}

	for _, tv := range versions {
		for _, sql := range positional {
			t.Run(tv.name+"/"+sql, func(t *testing.T) { check(t, sql, tv.v, tv.positional) })
		}
		for _, sql := range trailing {
			t.Run(tv.name+"/"+sql, func(t *testing.T) { check(t, sql, tv.v, instant) })
		}
	}
}

// In a compound ALTER on 8.0.28 the positional ADD COLUMN is INPLACE+rebuild, so the
// whole statement runs INPLACE and the trailing ADD COLUMN falls back to INPLACE+rebuild
// as well (issue #63).
func TestAddColumnPosition_SubOpResults(t *testing.T) {
	r := analyzeSQL(t, "ALTER TABLE test ADD COLUMN a2 INT AFTER id, ADD COLUMN b INT", v8_0_28, 1<<20)
	if len(r.SubOpResults) != 2 {
		t.Fatalf("SubOpResults len = %d, want 2", len(r.SubOpResults))
	}
	if c := r.SubOpResults[0].Classification; c.Algorithm != AlgoInplace || !c.RebuildsTable {
		t.Errorf("SubOpResults[0] (AFTER) = %s/rebuild=%v, want INPLACE/rebuild=true", c.Algorithm, c.RebuildsTable)
	}
	if c := r.SubOpResults[1].Classification; c.Algorithm != AlgoInplace || !c.RebuildsTable {
		t.Errorf("SubOpResults[1] (trailing) = %s/rebuild=%v, want INPLACE/rebuild=true", c.Algorithm, c.RebuildsTable)
	}
}

// An explicit ALGORITHM=INSTANT on a positional ADD COLUMN must be flagged on 8.0.28.
func TestAddColumnPosition_RequestedInstantRejected(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN a2 INT AFTER id, ALGORITHM=INSTANT",
		"ALTER TABLE test ADD COLUMN a2 INT AFTER id, ADD COLUMN b INT, ALGORITHM=INSTANT",
	} {
		r := analyzeSQL(t, sql, v8_0_28, 1<<20)
		if !hasWarning(r, "Requested ALGORITHM=INSTANT is not supported") {
			t.Errorf("%s: Warnings = %v, want rejection warning", sql, r.Warnings)
		}
	}
}

// Stronger overrides still win over the position rule.
func TestAddColumnPosition_ExpressionDefaultStillCopy(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE test ADD COLUMN j JSON DEFAULT (JSON_OBJECT()) AFTER id",
		"ALTER TABLE test ADD COLUMN a2 INT AFTER id, ADD COLUMN j JSON DEFAULT (JSON_OBJECT())",
	} {
		r := analyzeSQL(t, sql, v8_0_28, 1<<20)
		if r.Classification.Algorithm != AlgoCopy {
			t.Errorf("%s: Algorithm = %s, want COPY", sql, r.Classification.Algorithm)
		}
	}
}
