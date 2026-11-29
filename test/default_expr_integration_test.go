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
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

// TestIntegration_AddColumnDefault_MatchesServer checks dbsafe's ADD COLUMN verdict
// against what the real server accepts (issue #59): the statement must succeed with
// the algorithm dbsafe reports, and every cheaper algorithm must be rejected with
// ER_ALTER_OPERATION_NOT_SUPPORTED (1845).
func TestIntegration_AddColumnDefault_MatchesServer(t *testing.T) {
	cases := []struct {
		name string
		spec string // ALTER TABLE <table> <spec>
		want analyzer.Algorithm
	}{
		{"user report: JSON DEFAULT (JSON_OBJECT())", "add column test json default (json_object())", analyzer.AlgoCopy},
		{"parenthesized literal", "ADD COLUMN c VARCHAR(32) DEFAULT ('{}')", analyzer.AlgoCopy},
		{"expression on second column of a list", "ADD COLUMN (x INT, j JSON DEFAULT (JSON_OBJECT()))", analyzer.AlgoCopy},
		{"expression in second ADD of a compound ALTER", "ADD COLUMN x INT, ADD COLUMN j JSON DEFAULT (JSON_OBJECT())", analyzer.AlgoCopy},
		{"plain literal stays INSTANT", "ADD COLUMN n INT DEFAULT 0", analyzer.AlgoInstant},
		{"CURRENT_TIMESTAMP stays INSTANT", "ADD COLUMN ts2 TIMESTAMP DEFAULT CURRENT_TIMESTAMP", analyzer.AlgoInstant},
		// Changing the default of an existing column is metadata-only even with an expression.
		{"SET DEFAULT (expr) on existing column stays INSTANT", "ALTER COLUMN age SET DEFAULT (1)", analyzer.AlgoInstant},
	}
	order := []analyzer.Algorithm{analyzer.AlgoInstant, analyzer.AlgoInplace, analyzer.AlgoCopy}

	for _, server := range []struct{ name, dsn string }{
		{"standalone", getStandaloneDSN()},
		{"lts", getLTSDSN()},
	} {
		t.Run(server.name, func(t *testing.T) {
			if err := waitForMySQL(server.dsn, 30); err != nil {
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

			const table = "default_expr_test"
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					reset := func() {
						cleanupTestTable(db, table)
						if err := setupTestTable(db, table); err != nil {
							t.Fatal(err)
						}
					}
					reset()
					defer cleanupTestTable(db, table)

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
					got := result.Classification.Algorithm
					if got != tc.want {
						t.Fatalf("dbsafe Algorithm = %s, want %s (MySQL %s)", got, tc.want, version.String())
					}

					for _, algo := range order {
						if algo == got {
							break
						}
						_, err := db.Exec(stmt + ", ALGORITHM=" + string(algo))
						var me *mysqldrv.MySQLError
						if !errors.As(err, &me) || me.Number != 1845 {
							t.Errorf("ALGORITHM=%s: got err=%v, want error 1845 (dbsafe says %s is the cheapest)", algo, err, got)
							reset()
						}
					}
					if _, err := db.Exec(stmt + ", ALGORITHM=" + string(got)); err != nil {
						t.Errorf("ALGORITHM=%s (dbsafe verdict) rejected by MySQL %s: %v", got, version.String(), err)
					}
					if strings.Contains(result.Recommendation, "INSTANT") && got != analyzer.AlgoInstant {
						t.Errorf("Recommendation mentions INSTANT for a %s operation: %q", got, result.Recommendation)
					}
				})
			}
		})
	}
}
