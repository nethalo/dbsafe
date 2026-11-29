//go:build integration
// +build integration

package test

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/nethalo/dbsafe/internal/analyzer"
	"github.com/nethalo/dbsafe/internal/mysql"
)

// TestIntegration_CompoundRebuild_MatchesServer (issue #63): in a compound ALTER that
// cannot run INSTANT, dbsafe's RebuildsTable must match whether the server actually
// rebuilt the table (InnoDB TABLE_ID changes), and the statement must run with dbsafe's
// algorithm and lock.
func TestIntegration_CompoundRebuild_MatchesServer(t *testing.T) {
	cases := []struct {
		spec    string
		rebuild bool
	}{
		{"ADD COLUMN n INT, ADD INDEX ix_age (age)", true},
		{"ADD COLUMN n INT, ADD COLUMN m INT, ADD INDEX ix_age (age)", true},
		{"ADD COLUMN n INT, DROP INDEX idx_email", true},
		{"ADD COLUMN n INT, RENAME INDEX idx_email TO idx_e", true},
		{"DROP COLUMN age, ADD INDEX ix_name (name)", true},
		{"ADD COLUMN v2 INT AS (age * 2) VIRTUAL, ADD INDEX ix_name (name)", false},
		// A STORED generated column that is not first in the list still copies the table.
		{"ADD COLUMN (v2 INT AS (age * 2) VIRTUAL, s2 INT AS (age * 3) STORED), ADD INDEX ix_name (name)", true},
		{"ADD COLUMN (v2 INT AS (age * 2) VIRTUAL, s2 INT AS (age * 3) STORED)", true},
		{"ALTER COLUMN age SET DEFAULT 5, ADD INDEX ix_name (name)", false},
		{"MODIFY COLUMN status ENUM('active', 'inactive', 'archived') DEFAULT 'active', ADD INDEX ix_name (name)", false},
		// v is a VIRTUAL generated column added before each case: exercises IsVirtualGenerated
		// read from information_schema.COLUMNS.EXTRA.
		{"DROP COLUMN v, ADD INDEX ix_name (name)", false},
	}
	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "compound_rebuild_test"
		for _, tc := range cases {
			t.Run(tc.spec, func(t *testing.T) {
				cleanupTestTable(db, table)
				if err := setupTestTable(db, table); err != nil {
					t.Fatal(err)
				}
				defer cleanupTestTable(db, table)
				// Only the virtual-drop case gets a virtual column: on MySQL 8.0 a table with
				// virtual columns changes other compound ALTERs (they need COPY, see #73).
				if strings.HasPrefix(tc.spec, "DROP COLUMN v,") {
					if _, err := db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN v INT AS (CHAR_LENGTH(name)) VIRTUAL", table)); err != nil {
						t.Fatal(err)
					}
				}

				stmt := fmt.Sprintf("ALTER TABLE %s %s", table, tc.spec)
				result := analyzeOnServer(t, db, version, table, stmt)
				c := result.Classification
				if c.RebuildsTable != tc.rebuild {
					t.Errorf("dbsafe RebuildsTable = %v, want %v (%s, MySQL %s)", c.RebuildsTable, tc.rebuild, c.Algorithm, version.String())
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
					t.Errorf("server rebuilt the table = %v, dbsafe RebuildsTable = %v", rebuilt, c.RebuildsTable)
				}
			})
		}
	})
}
