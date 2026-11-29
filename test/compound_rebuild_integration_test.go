//go:build integration
// +build integration

package test

import (
	"database/sql"
	"fmt"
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
		{"DROP COLUMN age, ADD INDEX ix_name (name)", true},
		{"ADD COLUMN v INT AS (age * 2) VIRTUAL, ADD INDEX ix_name (name)", false},
		{"ALTER COLUMN age SET DEFAULT 5, ADD INDEX ix_name (name)", false},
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
