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

// TestIntegration_RequestedAlgorithm_MatchesServer (issue #72): a statement that asks for a
// valid but more expensive ALGORITHM= (or a stricter LOCK=) runs as asked. dbsafe's verdict
// must match what the server did with the statement as written: COPY copies the rows
// (rows affected > 0 on a table with rows), and RebuildsTable matches the InnoDB TABLE_ID.
func TestIntegration_RequestedAlgorithm_MatchesServer(t *testing.T) {
	specs := []string{
		"ADD COLUMN n INT, ALGORITHM=INPLACE",
		"ADD COLUMN n INT, ALGORITHM=INPLACE, LOCK=NONE",
		"ADD COLUMN n INT, ALGORITHM=COPY",
		"ALTER COLUMN age SET DEFAULT 5, ALGORITHM=INPLACE",
		"ALTER COLUMN age SET DEFAULT 5, ALGORITHM=COPY",
		"ADD INDEX ix_age (age), ALGORITHM=COPY",
		"ADD INDEX ix_age (age), LOCK=SHARED",
		"ADD COLUMN n INT, LOCK=SHARED",
		"ADD COLUMN n INT, ALTER COLUMN age SET DEFAULT 5, ALGORITHM=INPLACE",
		"ADD COLUMN n INT, ALGORITHM=DEFAULT",
	}
	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "requested_algorithm_test"
		for _, spec := range specs {
			t.Run(spec, func(t *testing.T) {
				cleanupTestTable(db, table)
				if err := setupTestTable(db, table); err != nil {
					t.Fatal(err)
				}
				defer cleanupTestTable(db, table)

				stmt := fmt.Sprintf("ALTER TABLE %s %s", table, spec)
				c := analyzeOnServer(t, db, version, table, stmt).Classification

				before := tableID(t, db, table)
				res, err := db.Exec(stmt)
				if err != nil {
					t.Fatalf("statement rejected by MySQL %s: %v", version.String(), err)
				}
				rows, _ := res.RowsAffected()
				if copied := rows > 0; copied != (c.Algorithm == analyzer.AlgoCopy) {
					t.Errorf("server copied rows = %v (rows affected %d), dbsafe = %s", copied, rows, c.Algorithm)
				}
				if rebuilt := tableID(t, db, table) != before; rebuilt != c.RebuildsTable {
					t.Errorf("server rebuilt the table = %v, dbsafe = %s/rebuild=%v", rebuilt, c.Algorithm, c.RebuildsTable)
				}
			})
		}
	})
}
