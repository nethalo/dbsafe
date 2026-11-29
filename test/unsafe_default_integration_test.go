//go:build integration
// +build integration

package test

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
	"github.com/nethalo/dbsafe/internal/analyzer"
	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

// TestIntegration_UnsafeDefault_MatchesServer checks issue #60 against the real
// server: when dbsafe flags an ADD COLUMN default as rejected, MySQL must reject the
// statement (ERROR 1674, or 3770 on older 8.0 for USER()-style functions); when it
// does not flag it, MySQL must accept it.
func TestIntegration_UnsafeDefault_MatchesServer(t *testing.T) {
	cases := []struct {
		expr   string
		reject bool
	}{
		{"UUID()", true},
		{"UUID_SHORT()", true},
		{"RAND()", true},
		{"FLOOR(RAND()*10)", true},
		{"SYSDATE()", true},
		{"CONCAT('x', UUID())", true},
		{"CURRENT_USER", true},
		{"USER()", true},
		{"SESSION_USER()", true},
		{"SYSTEM_USER()", true},
		{"RANDOM_BYTES(4)", true},
		{"RAND(1)", true},
		{"SLEEP(0)", true},
		{"VERSION()", true},
		{"GET_LOCK('a', 0)", true},
		{"RELEASE_ALL_LOCKS()", true},
		{"UNIX_TIMESTAMP()", false},
		{"DATABASE()", false},
		{"CURRENT_ROLE()", false},
		{"UTC_TIMESTAMP()", false},
		{"NOW()", false},
		{"CURRENT_DATE", false},
		{"CONNECTION_ID()", false},
		{"JSON_OBJECT()", false},
		{"'rand()'", false},
	}

	for _, server := range []struct {
		name, dsn string
		required  bool // fail instead of skip when unreachable
	}{
		// 8.0.28 rejects the USER() family with ERROR 3770 instead of 1674.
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

			const table = "unsafe_default_test"
			for _, tc := range cases {
				t.Run(tc.expr, func(t *testing.T) {
					cleanupTestTable(db, table)
					if err := setupTestTable(db, table); err != nil {
						t.Fatal(err)
					}
					defer cleanupTestTable(db, table)

					stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN x VARCHAR(64) DEFAULT (%s)", table, tc.expr)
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
					flagged := false
					for _, w := range result.Warnings {
						if strings.Contains(w, "MySQL will reject this statement with ERROR") {
							flagged = true
						}
					}
					if flagged != tc.reject {
						t.Fatalf("dbsafe flagged=%v, want %v (MySQL %s)", flagged, tc.reject, version.String())
					}

					_, err = db.Exec(stmt)
					var me *mysqldrv.MySQLError
					rejected := errors.As(err, &me) && (me.Number == 1674 || me.Number == 3770)
					if tc.reject && !rejected {
						t.Errorf("dbsafe says MySQL rejects it, but MySQL %s returned err=%v", version.String(), err)
					}
					if !tc.reject && err != nil {
						t.Errorf("dbsafe says it runs, but MySQL %s rejected it: %v", version.String(), err)
					}
				})
			}
		})
	}
}
