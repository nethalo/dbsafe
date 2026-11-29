//go:build integration
// +build integration

package test

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
	"github.com/nethalo/dbsafe/internal/analyzer"
	"github.com/nethalo/dbsafe/internal/mysql"
)

// TestIntegration_RenameColumn_MatchesServer (issue #71): RENAME COLUMN must be recognized,
// run with dbsafe's algorithm (and lock, for INPLACE), every cheaper algorithm must be
// rejected with 1845/1846, and RebuildsTable must match the server (InnoDB TABLE_ID).
func TestIntegration_RenameColumn_MatchesServer(t *testing.T) {
	specs := []string{
		"RENAME COLUMN age TO age2",
		"RENAME COLUMN email TO email2", // indexed (idx_email)
		"rename column `status` to `status2`",
		"RENAME COLUMN age TO age2, ADD INDEX ix_name (name)",
		"ADD COLUMN n INT, RENAME COLUMN age TO age2",
		"RENAME COLUMN age TO age2, MODIFY COLUMN name VARCHAR(200) NOT NULL",
		// Referenced by the child table's FOREIGN KEY: not INSTANT.
		"RENAME COLUMN id TO id2",
		"RENAME COLUMN id TO id2, ADD COLUMN n INT",
		"CHANGE COLUMN id id2 INT NOT NULL AUTO_INCREMENT",
	}
	order := []analyzer.Algorithm{analyzer.AlgoInstant, analyzer.AlgoInplace, analyzer.AlgoCopy}

	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "rename_column_test"
		const child = "rename_column_child"
		cleanup := func() {
			db.Exec("DROP TABLE IF EXISTS " + child)
			cleanupTestTable(db, table)
		}
		for _, spec := range specs {
			t.Run(spec, func(t *testing.T) {
				reset := func() {
					cleanup()
					if err := setupTestTable(db, table); err != nil {
						t.Fatal(err)
					}
					if _, err := db.Exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, pid INT, KEY (pid), CONSTRAINT fk_rc FOREIGN KEY (pid) REFERENCES %s (id))", child, table)); err != nil {
						t.Fatal(err)
					}
				}
				reset()
				defer cleanup()

				stmt := fmt.Sprintf("ALTER TABLE %s %s", table, spec)
				r := analyzeOnServer(t, db, version, table, stmt+", ALGORITHM=INSTANT")
				if spec != "RENAME COLUMN id TO id2, ADD COLUMN n INT" {
					r = analyzeOnServer(t, db, version, table, stmt)
				}
				c := r.Classification
				for _, w := range r.Warnings {
					if strings.Contains(w, "could not be fully parsed") {
						t.Errorf("unexpected warning: %s", w)
					}
				}

				for _, algo := range order {
					if algo == c.Algorithm {
						break
					}
					_, err := db.Exec(stmt + ", ALGORITHM=" + string(algo))
					var me *mysqldrv.MySQLError
					switch {
					case errors.As(err, &me) && (me.Number == 1845 || me.Number == 1846):
					case algo == analyzer.AlgoInstant && spec == "RENAME COLUMN id TO id2, ADD COLUMN n INT" &&
						errors.As(err, &me) && me.Number == 1146:
						// MySQL 8.0/8.4 bug: renaming an FK-referenced column together with
						// ADD COLUMN under ALGORITHM=INSTANT fails with a bogus "table doesn't
						// exist" but leaves the rename applied. Confirm it, then restore.
						var n int
						if err := db.QueryRow("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='testdb' AND TABLE_NAME=? AND COLUMN_NAME='id2'", table).Scan(&n); err != nil || n != 1 {
							t.Errorf("1146 without the rename applied (n=%d, err=%v): not the known MySQL bug", n, err)
						}
						if !hasWarningText(r.Warnings, "ERROR 1146") {
							t.Errorf("dbsafe did not warn about the MySQL bug: %v", r.Warnings)
						}
						reset()
					default:
						t.Errorf("ALGORITHM=%s: got err=%v, want 1845/1846 (dbsafe says %s is the cheapest)", algo, err, c.Algorithm)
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

func hasWarningText(ws []string, sub string) bool {
	for _, w := range ws {
		if strings.Contains(w, sub) {
			return true
		}
	}
	return false
}
