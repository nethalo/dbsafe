//go:build integration
// +build integration

package test

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
	"github.com/nethalo/dbsafe/internal/analyzer"
	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

// get8028DSN points at MySQL 8.0.28, the last release where INSTANT ADD COLUMN
// only supports trailing columns.
func get8028DSN() string {
	if dsn := os.Getenv("MYSQL_8028_DSN"); dsn != "" {
		return dsn
	}
	return "dbsafe:test_password@tcp(localhost:13313)/testdb"
}

// tableID returns the InnoDB TABLE_ID; it changes when an ALTER rebuilds the table.
// Needs the PROCESS privilege (granted by test/grant-process.sql).
func tableID(t *testing.T, db *sql.DB, table string) int64 {
	t.Helper()
	var id int64
	err := db.QueryRow("SELECT TABLE_ID FROM information_schema.INNODB_TABLES WHERE NAME = ?", "testdb/"+table).Scan(&id)
	if err != nil {
		t.Fatalf("reading TABLE_ID for %s (the dbsafe user needs GRANT PROCESS, see test/grant-process.sql): %v", table, err)
	}
	return id
}

// TestIntegration_AddColumnPosition_MatchesServer checks dbsafe's ADD COLUMN
// FIRST/AFTER verdict against the real server (issue #61): the statement must
// succeed with dbsafe's algorithm, every cheaper algorithm must fail with 1845,
// and dbsafe's RebuildsTable must match whether the server actually rebuilt the table.
func TestIntegration_AddColumnPosition_MatchesServer(t *testing.T) {
	specs := []struct {
		name       string
		spec       string
		positional bool
	}{
		{"AFTER", "ADD COLUMN a2 INT AFTER id", true},
		{"FIRST", "ADD COLUMN a2 INT FIRST", true},
		{"AFTER in compound ALTER", "ADD COLUMN a2 INT AFTER id, ADD COLUMN b INT", true},
		{"FIRST second in compound ALTER", "ADD COLUMN b INT, ADD COLUMN a2 INT FIRST", true},
		{"trailing", "ADD COLUMN b INT", false},
		{"two trailing", "ADD COLUMN b INT, ADD COLUMN c INT", false},
	}
	order := []analyzer.Algorithm{analyzer.AlgoInstant, analyzer.AlgoInplace, analyzer.AlgoCopy}

	for _, server := range []struct {
		name, dsn string
		required  bool // fail instead of skip when unreachable
	}{
		// 8.0.28 is the only server here where positional adds are not INSTANT, so
		// it is the one that actually exercises the fix: setting MYSQL_8028_DSN makes
		// an unreachable server a failure rather than a silent skip.
		{"8.0.28", get8028DSN(), os.Getenv("MYSQL_8028_DSN") != ""},
		{"standalone", getStandaloneDSN(), false},
		{"lts", getLTSDSN(), false},
	} {
		t.Run(server.name, func(t *testing.T) {
			if err := waitForMySQL(server.dsn, 30); err != nil {
				if server.required {
					t.Fatal("MySQL required by MYSQL_8028_DSN is not available:", err)
				}
				t.Skip("MySQL not available:", err)
			}
			db, err := sql.Open("mysql", server.dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			version, err := mysql.GetServerVersion(db)
			if err != nil {
				t.Fatal(err)
			}
			// Positional adds are INPLACE+rebuild only on 8.0.12-8.0.28.
			oldInstant := version.Major == 8 && version.Minor == 0 && version.Patch >= 12 && version.Patch <= 28

			const table = "column_position_test"
			for _, tc := range specs {
				t.Run(tc.name, func(t *testing.T) {
					reset := func() {
						cleanupTestTable(db, table)
						if err := setupTestTable(db, table); err != nil {
							t.Fatal(err)
						}
					}
					reset()
					defer cleanupTestTable(db, table)

					wantAlgo, wantRebuild := analyzer.AlgoInstant, false
					if tc.positional && oldInstant {
						wantAlgo, wantRebuild = analyzer.AlgoInplace, true
					}

					stmt := fmt.Sprintf("ALTER TABLE %s %s", table, tc.spec)
					parsed, err := parser.Parse(stmt)
					if err != nil {
						t.Fatalf("parse: %v", err)
					}
					meta, err := mysql.GetTableMetadata(db, "testdb", table)
					if err != nil {
						t.Fatalf("metadata: %v", err)
					}
					result := analyzer.Analyze(analyzer.Input{
						Parsed:    parsed,
						Meta:      meta,
						Topo:      &topology.Info{Type: topology.Standalone},
						Version:   version,
						ChunkSize: 10000,
					})
					c := result.Classification
					if c.Algorithm != wantAlgo || c.RebuildsTable != wantRebuild {
						t.Fatalf("dbsafe = %s/rebuild=%v, want %s/rebuild=%v (MySQL %s)",
							c.Algorithm, c.RebuildsTable, wantAlgo, wantRebuild, version.String())
					}

					for _, algo := range order {
						if algo == c.Algorithm {
							break
						}
						_, err := db.Exec(stmt + ", ALGORITHM=" + string(algo))
						var me *mysqldrv.MySQLError
						if !errors.As(err, &me) || me.Number != 1845 {
							t.Errorf("ALGORITHM=%s: got err=%v, want error 1845 (dbsafe says %s is the cheapest)", algo, err, c.Algorithm)
							reset()
						}
					}

					// Run with dbsafe's algorithm and, for INPLACE, its lock too (MySQL only
					// accepts LOCK=DEFAULT with ALGORITHM=INSTANT), so a wrong LOCK=NONE
					// claim is caught by the server.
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
}
