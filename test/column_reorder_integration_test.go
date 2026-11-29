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

// TestIntegration_ColumnReorder_MatchesServer (issue #65): moving a column with
// MODIFY/CHANGE ... FIRST/AFTER. dbsafe's algorithm (and lock, for INPLACE) must be
// accepted, every cheaper algorithm rejected with 1845/1846, and RebuildsTable must match
// whether the server rebuilt the table (InnoDB TABLE_ID).
func TestIntegration_ColumnReorder_MatchesServer(t *testing.T) {
	specs := []string{
		// Same type: INPLACE + rebuild (dbsafe used to say COPY for non-VARCHAR types).
		"MODIFY COLUMN age INT AFTER id",
		"MODIFY COLUMN status ENUM('active','inactive') AFTER id",
		"CHANGE COLUMN age age INT FIRST",
		"MODIFY COLUMN age INT AFTER id, ADD INDEX ix_name (name)",
		// Repeating the existing AUTO_INCREMENT is not a change.
		"MODIFY COLUMN id INT NOT NULL AUTO_INCREMENT AFTER age",
		// A collation change on an indexed column (idx_email) is COPY.
		"MODIFY COLUMN email VARCHAR(255) COLLATE utf8mb4_bin AFTER id",
		"CHANGE COLUMN email email VARCHAR(255) COLLATE utf8mb4_bin FIRST",
		// A character set change is COPY.
		"MODIFY COLUMN email VARCHAR(255) CHARACTER SET latin1 AFTER id",
		"CHANGE COLUMN email email VARCHAR(255) CHARACTER SET latin1 AFTER id",
		"MODIFY COLUMN email VARCHAR(255) AFTER id",
		"MODIFY COLUMN email VARCHAR(300) AFTER id",
		"MODIFY COLUMN status ENUM('active', 'inactive', 'archived') DEFAULT 'active' AFTER id",
		"CHANGE COLUMN age age2 INT AFTER id",
		"MODIFY COLUMN email VARCHAR(255) AFTER id, ADD INDEX ix_age (age)",
		"MODIFY COLUMN v INT AS (CHAR_LENGTH(name)) VIRTUAL AFTER id",
	}
	order := []analyzer.Algorithm{analyzer.AlgoInstant, analyzer.AlgoInplace, analyzer.AlgoCopy}

	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "column_reorder_test"
		for _, spec := range specs {
			t.Run(spec, func(t *testing.T) {
				reset := func() {
					cleanupTestTable(db, table)
					if err := setupTestTable(db, table); err != nil {
						t.Fatal(err)
					}
					// Only the virtual case gets a virtual column: on 8.0 a table with virtual
					// columns changes other ALTERs (#73).
					if strings.Contains(spec, " v INT AS") {
						if _, err := db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN v INT AS (CHAR_LENGTH(name)) VIRTUAL", table)); err != nil {
							t.Fatal(err)
						}
					}
				}
				reset()
				defer cleanupTestTable(db, table)

				stmt := fmt.Sprintf("ALTER TABLE %s %s", table, spec)
				c := analyzeOnServer(t, db, version, table, stmt).Classification

				// Known over-estimate: 8.4 moves an unchanged VIRTUAL column INSTANT, dbsafe
				// reports COPY until it can compare expressions (#75).
				overEstimate := version.Major == 8 && version.Minor == 4 && strings.Contains(spec, " VIRTUAL")
				for _, algo := range order {
					if algo == c.Algorithm || overEstimate {
						break
					}
					_, err := db.Exec(stmt + ", ALGORITHM=" + string(algo))
					var me *mysqldrv.MySQLError
					if !errors.As(err, &me) || (me.Number != 1845 && me.Number != 1846) {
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
