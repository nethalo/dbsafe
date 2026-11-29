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

// TestIntegration_SuggestedDDL_RunsOnServer executes dbsafe's suggested DDL (the
// copy-paste ALTER with ALGORITHM/LOCK hints) against the real server: it must be
// accepted. Before issue #64 every INSTANT suggestion carried LOCK=NONE and failed
// with ERROR 1221.
func TestIntegration_SuggestedDDL_RunsOnServer(t *testing.T) {
	specs := []string{
		"ADD COLUMN c2 INT",
		"ADD COLUMN c2 INT AFTER id",
		"ALTER COLUMN age SET DEFAULT 5",
		"ADD INDEX idx_age (age)",
		"DROP COLUMN age",
		"MODIFY COLUMN status ENUM('active', 'inactive', 'archived') DEFAULT 'active'",
	}

	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "suggested_ddl_test"
		for _, spec := range specs {
			t.Run(spec, func(t *testing.T) {
				cleanupTestTable(db, table)
				if err := setupTestTable(db, table); err != nil {
					t.Fatal(err)
				}
				defer cleanupTestTable(db, table)

				result := analyzeOnServer(t, db, version, table, fmt.Sprintf("ALTER TABLE %s %s", table, spec))
				// Every spec here is INSTANT or INPLACE on these servers, so a missing
				// suggestion means a misclassification: fail rather than skip.
				if result.OptimizedDDL == "" {
					t.Fatalf("no suggested DDL: dbsafe classified it as %s", result.Classification.Algorithm)
				}
				if result.Classification.Algorithm == analyzer.AlgoInstant && strings.Contains(result.OptimizedDDL, "LOCK=") {
					t.Errorf("INSTANT suggestion carries a LOCK clause: %q", result.OptimizedDDL)
				}
				if _, err := db.Exec(result.OptimizedDDL); err != nil {
					t.Errorf("suggested DDL rejected by MySQL %s: %q: %v", version.String(), result.OptimizedDDL, err)
				}
			})
		}
	})
}

// TestIntegration_InstantWithLock_Warns: a user-written ALGORITHM=INSTANT, LOCK=NONE
// must be flagged by dbsafe and rejected by MySQL with ERROR 1221.
func TestIntegration_InstantWithLock_Warns(t *testing.T) {
	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "instant_lock_test"
		cleanupTestTable(db, table)
		if err := setupTestTable(db, table); err != nil {
			t.Fatal(err)
		}
		defer cleanupTestTable(db, table)

		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN c2 INT, ALGORITHM=INSTANT, LOCK=NONE", table)
		result := analyzeOnServer(t, db, version, table, stmt)
		warned := false
		for _, w := range result.Warnings {
			if strings.Contains(w, "ERROR 1221") {
				warned = true
			}
		}
		if !warned {
			t.Errorf("dbsafe did not warn about ERROR 1221: %v", result.Warnings)
		}
		_, err := db.Exec(stmt)
		var me *mysqldrv.MySQLError
		if !errors.As(err, &me) || me.Number != 1221 {
			t.Errorf("MySQL %s: got err=%v, want ERROR 1221", version.String(), err)
		}

		// LOCK=NONE without an explicit ALGORITHM is accepted and not flagged.
		stmt = fmt.Sprintf("ALTER TABLE %s ADD COLUMN c3 INT, LOCK=NONE", table)
		result = analyzeOnServer(t, db, version, table, stmt)
		for _, w := range result.Warnings {
			if strings.Contains(w, "ERROR 1221") {
				t.Errorf("unexpected 1221 warning for LOCK=NONE without ALGORITHM: %q", w)
			}
		}
		if _, err := db.Exec(stmt); err != nil {
			t.Errorf("MySQL %s rejected %q: %v", version.String(), stmt, err)
		}
	})
}

// forEachServer runs fn against MySQL 8.0.28, standalone 8.0 and 8.4 LTS. Setting
// MYSQL_8028_DSN makes an unreachable 8.0.28 a failure instead of a skip.
func forEachServer(t *testing.T, fn func(t *testing.T, db *sql.DB, version mysql.ServerVersion)) {
	t.Helper()
	for _, server := range []struct {
		name, dsn string
		required  bool
	}{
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
			fn(t, db, version)
		})
	}
}

// analyzeOnServer parses stmt and runs the full analysis with live table metadata.
func analyzeOnServer(t *testing.T, db *sql.DB, version mysql.ServerVersion, table, stmt string) *analyzer.Result {
	t.Helper()
	parsed, err := parser.Parse(stmt)
	if err != nil {
		t.Fatalf("parse %q: %v", stmt, err)
	}
	meta, err := mysql.GetTableMetadata(db, "testdb", table)
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	return analyzer.Analyze(analyzer.Input{
		Parsed:    parsed,
		Meta:      meta,
		Topo:      &topology.Info{Type: topology.Standalone},
		Version:   version,
		ChunkSize: 10000,
	})
}

// TestIntegration_SuggestedDDL_KeepsLiteralText (issue #68): running dbsafe's suggested
// DDL must store exactly the comment the user wrote, even when it contains ", lock none"
// or "algorithm=" text.
func TestIntegration_SuggestedDDL_KeepsLiteralText(t *testing.T) {
	const comment = "x, lock none; algorithm=inplace"
	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "literal_text_test"
		cleanupTestTable(db, table)
		if err := setupTestTable(db, table); err != nil {
			t.Fatal(err)
		}
		defer cleanupTestTable(db, table)

		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN c2 INT COMMENT '%s', LOCK=NONE", table, comment)
		result := analyzeOnServer(t, db, version, table, stmt)
		if result.OptimizedDDL == "" {
			t.Fatalf("no suggested DDL: dbsafe classified it as %s", result.Classification.Algorithm)
		}
		if _, err := db.Exec(result.OptimizedDDL); err != nil {
			t.Fatalf("suggested DDL rejected by MySQL %s: %q: %v", version.String(), result.OptimizedDDL, err)
		}
		var got string
		if err := db.QueryRow(`SELECT COLUMN_COMMENT FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = 'testdb' AND TABLE_NAME = ? AND COLUMN_NAME = 'c2'`, table).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != comment {
			t.Errorf("stored comment = %q, want %q (suggested DDL: %q)", got, comment, result.OptimizedDDL)
		}
	})
}

// TestIntegration_SuggestedDDL_WithComments (review of #68): suggestions built from
// statements with comments around the ALGORITHM/LOCK options must still run.
func TestIntegration_SuggestedDDL_WithComments(t *testing.T) {
	specs := []string{
		"ADD COLUMN c2 INT, LOCK=NONE/* online */",
		"ADD COLUMN c2 INT, /* online */ LOCK=NONE",
		"ADD COLUMN c2 INT, LOCK=NONE -- why",
		"ADD COLUMN c2 INT /*!80013 COMMENT 'v' */",
	}
	forEachServer(t, func(t *testing.T, db *sql.DB, version mysql.ServerVersion) {
		const table = "comments_ddl_test"
		for _, spec := range specs {
			t.Run(spec, func(t *testing.T) {
				cleanupTestTable(db, table)
				if err := setupTestTable(db, table); err != nil {
					t.Fatal(err)
				}
				defer cleanupTestTable(db, table)
				result := analyzeOnServer(t, db, version, table, fmt.Sprintf("ALTER TABLE %s %s", table, spec))
				if result.OptimizedDDL == "" {
					t.Fatalf("no suggested DDL: dbsafe classified it as %s", result.Classification.Algorithm)
				}
				if _, err := db.Exec(result.OptimizedDDL); err != nil {
					t.Errorf("suggested DDL rejected by MySQL %s: %q: %v", version.String(), result.OptimizedDDL, err)
				}
			})
		}
	})
}
