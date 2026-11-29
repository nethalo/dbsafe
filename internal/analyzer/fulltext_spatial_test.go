package analyzer

// fulltext_spatial_test.go covers issue #79. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13
// (InnoDB TABLE_ID, rows affected, ERROR 1845/1846):
//   - a table with a FULLTEXT index: ADD/DROP of a regular column (even where it would be
//     INSTANT) and any table rebuild (NOT NULL, type change, FORCE) are COPY;
//   - a table with a SPATIAL index: a table rebuild runs INPLACE but LOCK=NONE is rejected
//     (writes blocked), and DROP COLUMN is not INSTANT; a trailing ADD COLUMN stays INSTANT;
//   - operations that do not rebuild (SET DEFAULT, RENAME COLUMN, VARCHAR extension, ENUM
//     append, ADD/DROP/RENAME INDEX, ADD of a VIRTUAL column) are unaffected.

import (
	"testing"

	"github.com/nethalo/dbsafe/internal/mysql"
)

func indexedInput(t *testing.T, sql string, v mysql.ServerVersion, idxType string) Input {
	t.Helper()
	in := virtualInput(t, sql, v, false)
	in.Meta.Indexes = append(in.Meta.Indexes, mysql.IndexInfo{Name: "special", Columns: []string{"name"}, NonUnique: true, Type: idxType})
	return in
}

func TestFulltextTable(t *testing.T) {
	copyAll := []string{
		"ALTER TABLE tv ADD COLUMN n INT",
		"ALTER TABLE tv ADD COLUMN n INT FIRST",
		"ALTER TABLE tv DROP COLUMN age",
		"ALTER TABLE tv MODIFY COLUMN age INT NOT NULL",
		"ALTER TABLE tv MODIFY COLUMN age BIGINT",
		"ALTER TABLE tv FORCE",
		"ALTER TABLE tv ADD COLUMN n INT, ADD INDEX kn (x)",
	}
	unchanged := []struct {
		sql  string
		want Algorithm
	}{
		{"ALTER TABLE tv ALTER COLUMN age SET DEFAULT 5", AlgoInstant},
		{"ALTER TABLE tv RENAME COLUMN x TO x2", AlgoInstant},
		{"ALTER TABLE tv ADD INDEX kn (x)", AlgoInplace},
		{"ALTER TABLE tv DROP INDEX kx", AlgoInplace},
		{"ALTER TABLE tv ADD COLUMN v INT AS (age*2) VIRTUAL", AlgoInstant},
	}
	for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
		for _, sql := range copyAll {
			r := Analyze(indexedInput(t, sql, v, "FULLTEXT"))
			if c := r.Classification; c.Algorithm != AlgoCopy || !c.RebuildsTable || c.Lock != LockShared {
				t.Errorf("%s on %s: %s/%s/rebuild=%v, want COPY/SHARED/rebuild", sql, v.String(), c.Algorithm, c.Lock, c.RebuildsTable)
			}
			// A type change is COPY on any table, so no FULLTEXT-specific explanation is added.
			if sql != "ALTER TABLE tv MODIFY COLUMN age BIGINT" && !hasWarning(r, "FULLTEXT") {
				t.Errorf("%s on %s: warnings %v, want the FULLTEXT explanation", sql, v.String(), r.Warnings)
			}
			for i, sr := range r.SubOpResults {
				if sr.Classification.Algorithm != AlgoCopy {
					t.Errorf("%s: sub-op %d = %s inside a COPY statement", sql, i, sr.Classification.Algorithm)
				}
			}
		}
		for _, u := range unchanged {
			if c := Analyze(indexedInput(t, u.sql, v, "FULLTEXT")).Classification; c.Algorithm != u.want {
				t.Errorf("%s on %s: %s, want %s", u.sql, v.String(), c.Algorithm, u.want)
			}
		}
		// An explicit ALGORITHM=INSTANT/INPLACE on a forced COPY is rejected.
		r := Analyze(indexedInput(t, "ALTER TABLE tv ADD COLUMN n INT, ALGORITHM=INSTANT", v, "FULLTEXT"))
		if !hasWarning(r, "Requested ALGORITHM=INSTANT is not supported") {
			t.Errorf("%s: requested INSTANT must be flagged: %v", v.String(), r.Warnings)
		}
	}
	// Index type is matched case-insensitively; a table without it is unaffected.
	if c := Analyze(indexedInput(t, "ALTER TABLE tv ADD COLUMN n INT", v8_0_35, "fulltext")).Classification; c.Algorithm != AlgoCopy {
		t.Errorf("lowercase index type: %s, want COPY", c.Algorithm)
	}
	if c := Analyze(indexedInput(t, "ALTER TABLE tv ADD COLUMN n INT", v8_0_35, "BTREE")).Classification; c.Algorithm != AlgoInstant {
		t.Errorf("BTREE table: %s, want INSTANT", c.Algorithm)
	}
}

func TestSpatialTable(t *testing.T) {
	type want struct {
		algo    Algorithm
		lock    LockLevel
		rebuild bool
	}
	shared := want{AlgoInplace, LockShared, true}
	tests := []struct {
		sql             string
		v8028, v80, v84 want
	}{
		{"ALTER TABLE tv ADD COLUMN n INT", want{AlgoInstant, LockNone, false}, want{AlgoInstant, LockNone, false}, want{AlgoInstant, LockNone, false}},
		{"ALTER TABLE tv ADD COLUMN n INT FIRST", shared, want{AlgoInstant, LockNone, false}, want{AlgoInstant, LockNone, false}},
		{"ALTER TABLE tv DROP COLUMN age", shared, shared, shared},
		{"ALTER TABLE tv MODIFY COLUMN age INT NOT NULL", shared, shared, shared},
		{"ALTER TABLE tv FORCE", shared, shared, shared},
		{"ALTER TABLE tv ADD COLUMN n INT, ADD INDEX kn (x)", shared, shared, shared},
		{"ALTER TABLE tv MODIFY COLUMN age BIGINT", want{AlgoCopy, LockShared, true}, want{AlgoCopy, LockShared, true}, want{AlgoCopy, LockShared, true}},
		{"ALTER TABLE tv ADD INDEX kn (x)", want{AlgoInplace, LockNone, false}, want{AlgoInplace, LockNone, false}, want{AlgoInplace, LockNone, false}},
	}
	for _, tt := range tests {
		for _, tc := range []struct {
			v mysql.ServerVersion
			w want
		}{{v8_0_28, tt.v8028}, {v8_0_35, tt.v80}, {v8_4_0, tt.v84}} {
			r := Analyze(indexedInput(t, tt.sql, tc.v, "SPATIAL"))
			if c := r.Classification; c.Algorithm != tc.w.algo || c.Lock != tc.w.lock || c.RebuildsTable != tc.w.rebuild {
				t.Errorf("%s on %s: %s/%s/rebuild=%v, want %s/%s/rebuild=%v", tt.sql, tc.v.String(), c.Algorithm, c.Lock, c.RebuildsTable, tc.w.algo, tc.w.lock, tc.w.rebuild)
			}
		}
	}
	// LOCK=NONE on a spatial rebuild is rejected; ALGORITHM=INPLACE on a spatial ADD COLUMN
	// rebuilds with writes blocked (measured).
	r := Analyze(indexedInput(t, "ALTER TABLE tv MODIFY COLUMN age INT NOT NULL, LOCK=NONE", v8_0_35, "SPATIAL"))
	if !hasWarning(r, "LOCK=NONE is not supported") {
		t.Errorf("LOCK=NONE must be flagged: %v", r.Warnings)
	}
	r = Analyze(indexedInput(t, "ALTER TABLE tv ADD COLUMN n INT, ALGORITHM=INPLACE", v8_0_35, "SPATIAL"))
	if c := r.Classification; c.Algorithm != AlgoInplace || c.Lock != LockShared || !c.RebuildsTable {
		t.Errorf("requested INPLACE on a spatial table: %s/%s/rebuild=%v, want INPLACE/SHARED/rebuild", c.Algorithm, c.Lock, c.RebuildsTable)
	}
}
