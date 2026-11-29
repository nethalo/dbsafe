package analyzer

// fulltext_spatial_test.go covers issue #79. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13
// (InnoDB TABLE_ID, rows affected, ERROR 1845/1846):
//   - a table with a FULLTEXT index: ADD/DROP of a regular column (even where it would be
//     INSTANT) and any table rebuild (NOT NULL, type change, FORCE) are COPY;
//   - a table with a SPATIAL index: a table rebuild runs INPLACE but LOCK=NONE is rejected
//     (writes blocked); INSTANT operations stay INSTANT (DROP of an indexed column is never
//     INSTANT, on any table);
//   - only the first FULLTEXT index rebuilds; a second one is INPLACE/SHARED, no rebuild;
//   - CHANGE COLUMN that only flips NULL/NOT NULL rebuilds INPLACE, on any table;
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
		"ALTER TABLE tv CHANGE COLUMN age age INT NOT NULL",
		"ALTER TABLE tv ADD COLUMN n INT, DROP COLUMN age",
		"ALTER TABLE tv ADD COLUMN n INT, ADD FULLTEXT INDEX ft2 (name)",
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
		// A second FULLTEXT index does not rebuild (only the first adds FTS_DOC_ID).
		r0 := Analyze(indexedInput(t, "ALTER TABLE tv ADD FULLTEXT INDEX ft2 (name)", v, "FULLTEXT"))
		if c := r0.Classification; c.Algorithm != AlgoInplace || c.Lock != LockShared || c.RebuildsTable {
			t.Errorf("second FULLTEXT on %s: %s/%s/rebuild=%v, want INPLACE/SHARED/no rebuild", v.String(), c.Algorithm, c.Lock, c.RebuildsTable)
		}
		if hasWarning(r0, "ERROR 1846") {
			t.Errorf("second FULLTEXT on %s must not claim a rejection: %v", v.String(), r0.Warnings)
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
		{"ALTER TABLE tv DROP COLUMN age", shared, want{AlgoInstant, LockNone, false}, want{AlgoInstant, LockNone, false}},
		{"ALTER TABLE tv DROP COLUMN x", shared, shared, shared}, // x is indexed: never INSTANT
		{"ALTER TABLE tv ADD COLUMN n INT, DROP COLUMN x", shared, shared, shared},
		{"ALTER TABLE tv CHANGE COLUMN age age INT NOT NULL", shared, shared, shared},
		{"ALTER TABLE tv ADD FULLTEXT INDEX ft2 (name)", shared, shared, shared}, // first FULLTEXT rebuilds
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
			// The per-sub-operation breakdown never claims less than the statement does.
			for i, sr := range r.SubOpResults {
				if sc := sr.Classification; tc.w.algo == AlgoInplace && (sc.Algorithm == AlgoInstant || sc.Lock != tc.w.lock) {
					t.Errorf("%s on %s: sub-op %d = %s/%s inside an %s/%s statement", tt.sql, tc.v.String(), i, sc.Algorithm, sc.Lock, tc.w.algo, tc.w.lock)
				}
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
	if !hasWarning(r, "SPATIAL") {
		t.Errorf("requested INPLACE on a spatial table must explain the lock: %v", r.Warnings)
	}
}

// TestChangeColumnNullability: CHANGE COLUMN that keeps the type but flips NULL/NOT NULL
// rebuilds the table INPLACE on any table (verified on 8.0.28, 8.0.46, 8.4.13). Without
// NULL/NOT NULL, or when it matches the current column, nothing changes.
func TestChangeColumnNullability(t *testing.T) {
	for _, v := range []mysql.ServerVersion{v8_0_28, v8_0_35, v8_4_0} {
		for _, sql := range []string{
			"ALTER TABLE tv CHANGE COLUMN age age INT NOT NULL",
			"ALTER TABLE tv CHANGE COLUMN AGE age2 int NOT NULL",
			"ALTER TABLE tv ADD COLUMN n INT, CHANGE COLUMN age age INT NOT NULL",
		} {
			c := Analyze(virtualInput(t, sql, v, false)).Classification
			if c.Algorithm != AlgoInplace || c.Lock != LockNone || !c.RebuildsTable {
				t.Errorf("%s on %s: %s/%s/rebuild=%v, want INPLACE/NONE/rebuild", sql, v.String(), c.Algorithm, c.Lock, c.RebuildsTable)
			}
		}
		for _, sql := range []string{
			"ALTER TABLE tv CHANGE COLUMN age age2 INT NULL",
			"ALTER TABLE tv CHANGE COLUMN age age2 INT",
		} {
			if c := Analyze(virtualInput(t, sql, v, false)).Classification; c.RebuildsTable {
				t.Errorf("%s on %s: rebuild=%v, want no rebuild (nullability unchanged)", sql, v.String(), c.RebuildsTable)
			}
		}
		// A type change stays COPY.
		if c := Analyze(virtualInput(t, "ALTER TABLE tv CHANGE COLUMN age age BIGINT NOT NULL", v, false)).Classification; c.Algorithm != AlgoCopy {
			t.Errorf("type change on %s: %s, want COPY", v.String(), c.Algorithm)
		}
	}
}
