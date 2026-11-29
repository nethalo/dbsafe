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

// TestIntegration_FulltextSpatial_MatchesServer (issue #79): on a table with a FULLTEXT or
// SPATIAL index (and on a plain table, for the CHANGE nullability and FULLTEXT cases), dbsafe's algorithm (and lock, for INPLACE) must be accepted, every cheaper
// algorithm rejected, LOCK=NONE rejected when dbsafe says SHARED, and RebuildsTable must
// match the server (InnoDB TABLE_ID).
func TestIntegration_FulltextSpatial_MatchesServer(t *testing.T) {
	tables := map[string]string{
		"fulltext": "CREATE TABLE %s (id INT PRIMARY KEY AUTO_INCREMENT, body TEXT, name VARCHAR(50), age INT, e ENUM('a','b'), KEY ka (age), FULLTEXT KEY ft (body)) ENGINE=InnoDB",
		"spatial":  "CREATE TABLE %s (id INT PRIMARY KEY AUTO_INCREMENT, body TEXT, name VARCHAR(50), age INT, e ENUM('a','b'), pt POINT NOT NULL SRID 0, KEY ka (age), SPATIAL KEY sp (pt)) ENGINE=InnoDB",
		"plain":    "CREATE TABLE %s (id INT PRIMARY KEY AUTO_INCREMENT, body TEXT, name VARCHAR(50), age INT, e ENUM('a','b'), KEY ka (age)) ENGINE=InnoDB",
	}
	inserts := map[string]string{
		"fulltext": "INSERT INTO %s (body, name, age, e) VALUES ('a b', 'x', 1, 'a'), ('c d', 'y', 2, 'b')",
		"spatial":  "INSERT INTO %s (body, name, age, e, pt) VALUES ('a b', 'x', 1, 'a', POINT(1, 1)), ('c d', 'y', 2, 'b', POINT(2, 2))",
		"plain":    "INSERT INTO %s (body, name, age, e) VALUES ('a b', 'x', 1, 'a'), ('c d', 'y', 2, 'b')",
	}
	specs := []string{
		"ADD COLUMN n INT",
		"ADD COLUMN n INT FIRST",
		"DROP COLUMN age",
		"ALTER COLUMN age SET DEFAULT 5",
		"RENAME COLUMN name TO name2",
		"MODIFY COLUMN name VARCHAR(60)",
		"MODIFY COLUMN e ENUM('a','b','c')",
		"MODIFY COLUMN age INT NOT NULL",
		"MODIFY COLUMN age BIGINT",
		"ADD INDEX kn (name)",
		"DROP INDEX ka",
		"FORCE",
		"ADD COLUMN v INT AS (age * 2) VIRTUAL",
		"ADD COLUMN n INT, ADD INDEX kn (name)",
		"CHANGE COLUMN age age INT NOT NULL",
		"DROP COLUMN e",
		"ADD COLUMN n INT, DROP COLUMN e",
		"ADD COLUMN n INT, DROP COLUMN age",
		"ADD FULLTEXT INDEX ft2 (name)",
		"ADD COLUMN n INT, ADD FULLTEXT INDEX ft2 (name)",
	}
	order := []analyzer.Algorithm{analyzer.AlgoInstant, analyzer.AlgoInplace, analyzer.AlgoCopy}

	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "index_type_test"
		for _, kind := range []string{"fulltext", "spatial", "plain"} {
			for _, spec := range specs {
				t.Run(kind+"/"+spec, func(t *testing.T) {
					reset := func() {
						db.Exec("DROP TABLE IF EXISTS " + table)
						for _, q := range []string{tables[kind], inserts[kind]} {
							if _, err := db.Exec(fmt.Sprintf(q, table)); err != nil {
								t.Fatal(err)
							}
						}
					}
					reset()
					defer db.Exec("DROP TABLE IF EXISTS " + table)

					stmt := fmt.Sprintf("ALTER TABLE %s %s", table, spec)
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
		}
	})
}
