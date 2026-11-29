//go:build integration
// +build integration

package test

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
	"github.com/nethalo/dbsafe/internal/analyzer"
	"github.com/nethalo/dbsafe/internal/mysql"
)

// TestIntegration_VirtualColumn_MatchesServer (issue #73): VIRTUAL generated columns force
// COPY in some statements. dbsafe's algorithm (and lock, for INPLACE) must be accepted,
// every cheaper algorithm rejected with 1845/1846, and RebuildsTable must match the server.
func TestIntegration_VirtualColumn_MatchesServer(t *testing.T) {
	cases := []struct {
		spec       string
		hasVirtual bool // the table gets v INT AS (CHAR_LENGTH(name)) VIRTUAL first
	}{
		// Rule A (8.0): the table already has a VIRTUAL column.
		{"DROP COLUMN age", true},
		{"DROP COLUMN age, ADD INDEX ix_name (name)", true},
		{"ADD COLUMN n INT FIRST", true},
		{"ADD COLUMN n INT AFTER id, ADD INDEX ix_name (name)", true},
		{"ADD COLUMN n INT, ADD INDEX ix_name (name)", true},
		{"MODIFY COLUMN age INT NOT NULL", true},
		// Rule B: the statement adds or drops a VIRTUAL column.
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, MODIFY COLUMN age INT NOT NULL", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, MODIFY COLUMN name VARCHAR(200) NOT NULL", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, RENAME INDEX idx_email TO idx_e", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, ALTER COLUMN age SET DEFAULT 3, ADD INDEX ix_name (name)", false},
		{"ADD COLUMN (n INT, v2 INT AS (age * 2) VIRTUAL), ADD INDEX ix_name (name)", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, ADD INDEX ix_name (name)", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, DROP INDEX idx_email", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, ADD COLUMN n INT", false},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, DROP COLUMN status", false},
		{"DROP COLUMN v, MODIFY COLUMN age INT NOT NULL", true},
		{"DROP COLUMN v, ADD INDEX ix_name (name)", true},
		// An index on a new VIRTUAL column: INPLACE with LOCK=SHARED; with a VIRTUAL drop: COPY.
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, ADD INDEX iv (v2)", false},
		{"ADD COLUMN (v2 INT AS (age * 2) VIRTUAL, v3 INT AS (age * 3) VIRTUAL), ADD INDEX iv3 (v3)", false},
		{"DROP COLUMN v, ADD COLUMN v2 INT AS (age * 2) VIRTUAL, ADD INDEX iv (v2)", true},
	}
	order := []analyzer.Algorithm{analyzer.AlgoInstant, analyzer.AlgoInplace, analyzer.AlgoCopy}

	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "virtual_column_test"
		for _, tc := range cases {
			t.Run(tc.spec, func(t *testing.T) {
				reset := func() {
					cleanupTestTable(db, table)
					if err := setupTestTable(db, table); err != nil {
						t.Fatal(err)
					}
					if tc.hasVirtual {
						if _, err := db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN v INT AS (CHAR_LENGTH(name)) VIRTUAL", table)); err != nil {
							t.Fatal(err)
						}
					}
				}
				reset()
				defer cleanupTestTable(db, table)

				stmt := fmt.Sprintf("ALTER TABLE %s %s", table, tc.spec)
				c := analyzeOnServer(t, db, version, table, stmt).Classification

				for _, algo := range order {
					if algo == c.Algorithm {
						break
					}
					_, err := db.Exec(stmt + ", ALGORITHM=" + string(algo))
					var me *mysqldrv.MySQLError
					if !errors.As(err, &me) || (me.Number != 1845 && me.Number != 1846) {
						t.Errorf("ALGORITHM=%s: got err=%v, want 1845/1846 (dbsafe says %s is the cheapest)", algo, err, c.Algorithm)
						reset()
					}
				}

				// A LOCK cheaper than dbsafe's must be rejected too.
				if c.Algorithm == analyzer.AlgoInplace && c.Lock == analyzer.LockShared {
					_, err := db.Exec(stmt + ", ALGORITHM=INPLACE, LOCK=NONE")
					var me *mysqldrv.MySQLError
					if !errors.As(err, &me) || me.Number != 1846 {
						t.Errorf("LOCK=NONE: got err=%v, want 1846 (dbsafe says LOCK=SHARED)", err)
						reset()
					}
				}
				verdict := ", ALGORITHM=" + string(c.Algorithm)
				if c.Algorithm == analyzer.AlgoInplace {
					verdict += ", LOCK=" + string(c.Lock)
				}
				before := tableID(t, db, table)
				if _, err := db.Exec(stmt + verdict); err != nil {
					t.Fatalf("%s (dbsafe verdict) rejected by MySQL %s: %v", verdict, version.String(), err)
				}
				if rebuilt := tableID(t, db, table) != before; rebuilt != c.RebuildsTable {
					t.Errorf("server rebuilt the table = %v, dbsafe = %s/rebuild=%v", rebuilt, c.Algorithm, c.RebuildsTable)
				}
			})
		}
	})
}
