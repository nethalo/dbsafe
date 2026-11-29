# Changelog

All notable changes to dbsafe are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/) and the project adheres to [Semantic Versioning](https://semver.org/).

---

## [Unreleased]

## [0.6.9] - 2026-11-29

### Fixed
- Tables with a FULLTEXT index: adding or dropping a column (even where it would be INSTANT) and any change that rebuilds the table copy the table with writes blocked; dbsafe reported INSTANT or INPLACE with `LOCK=NONE`. Tables with a SPATIAL index: a rebuild blocks writes (`LOCK=NONE` rejected). A second FULLTEXT index no longer reported as a table copy (only the first rebuilds). `CHANGE COLUMN` that only flips `NULL`/`NOT NULL` rebuilds the table on any table; dbsafe reported INSTANT. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#79)

## [0.6.8] - 2026-11-29

### Fixed
- `ALTER TABLE ... RENAME COLUMN a TO b` was not recognized: alone it was reported as unparseable and DANGEROUS, and inside a compound `ALTER` it forced the worst case (COPY, writes blocked). It is now classified like MySQL runs it: INSTANT from 8.0.28 (INPLACE, metadata-only before), INPLACE without a rebuild when another table's FOREIGN KEY references the column, with existence checks and a `RENAME COLUMN b TO a` rollback. `CHANGE COLUMN` used as a rename of such a column is no longer reported INSTANT either. Column-existence warnings no longer depend on letter case, and identifiers in rename rollbacks are escaped. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#71)
- An explicit `ALGORITHM=INPLACE` / `ALGORITHM=COPY` (or a stricter `LOCK=`) in the statement was ignored: dbsafe reported the cheaper verdict (e.g. `ADD COLUMN ..., ALGORITHM=INPLACE` as INSTANT without rebuild) although MySQL runs what is asked. The classification, risk, recommendation and disk estimate now describe what runs; the warning and the suggested DDL still point at the cheaper mode. `LOCK=` without `ALGORITHM=` keeps an INSTANT operation INSTANT, `ALGORITHM=COPY, LOCK=NONE` is flagged as rejected, the per-sub-operation list follows the requested algorithm, the recommendation starts with "Remove ALGORITHM=..." when the clause is what makes it expensive, and `LOCK=EXCLUSIVE` is described as blocking reads too. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#72)
- VIRTUAL generated columns: an `ALTER` that adds or drops a VIRTUAL column together with another change (other than a non-unique `ADD INDEX` / `DROP INDEX` or another virtual column), and — on MySQL 8.0 — dropping a column or adding one with `FIRST`/`AFTER` on a table that has a VIRTUAL column, cannot run INPLACE (ERROR 1846) and copy the table with writes blocked. dbsafe reported INPLACE with `LOCK=NONE`; it now reports COPY and explains why. An index on a VIRTUAL column added by the same statement is built with writes blocked (LOCK=SHARED), and an explicit `ALGORITHM=INPLACE` that these rules make impossible is flagged as rejected. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#73)

## [0.6.7] - 2026-11-29

### Fixed
- Moving a column with `MODIFY`/`CHANGE ... FIRST/AFTER` is never INSTANT and always rebuilds the table. dbsafe reported a cheaper result when the type change itself was cheap (VARCHAR extension → no rebuild, ENUM append → INSTANT) and ignored the reorder of `CHANGE COLUMN` and of compound `ALTER`s. Moving a regular column without changing its type is now INPLACE with a rebuild (concurrent writes allowed); a real type or character set change is COPY; a generated column move is reported as COPY (exact on 8.0; 8.4 can be cheaper, see #75). Verified on MySQL 8.0.28, 8.0.29, 8.0.46 and 8.4.13 (#65)
- The suggested DDL and the gh-ost / pt-osc `--alter` spec could silently change the user's own text: removing `ALGORITHM=`/`LOCK=` options also matched inside string literals, so `COMMENT 'x, lock none'` became `COMMENT 'x'`. Quotes, quoted identifiers and comments are now left untouched (#68)
- A compound `ALTER` that mixes an INSTANT `ADD COLUMN` / `DROP COLUMN` with an operation that cannot run INSTANT (e.g. `ADD INDEX`, `DROP INDEX`) was reported without a table rebuild. The statement runs INPLACE and those column changes rebuild the table; dbsafe now says so, including `ADD COLUMN (a ..., b ...)` lists where a regular column is not the first. The per-sub-operation list no longer shows INSTANT inside an INPLACE or COPY statement. Virtual generated columns, defaults, renames and ENUM appends still do not rebuild. Verified on MySQL 8.0.28, 8.0.29, 8.0.46 and 8.4.13 (#63)

## [0.6.6] - 2026-11-29

### Fixed
- Every suggested INSTANT DDL ended in `ALGORITHM=INSTANT, LOCK=NONE`, which MySQL rejects with ERROR 1221 (only `LOCK=DEFAULT` is allowed with INSTANT). Suggested INSTANT DDL now carries only `ALGORITHM=INSTANT`; INPLACE suggestions keep their `LOCK` clause. dbsafe also warns when the statement itself combines `ALGORITHM=INSTANT` with an explicit `LOCK`. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#64)
- `ADD COLUMN ... FIRST/AFTER` on MySQL 8.0.12–8.0.28 inside a compound `ALTER` was reported as `INSTANT` (with a suggested `ALGORITHM=INSTANT` DDL that MySQL rejects). Positional `ADD COLUMN` on those versions is now `INPLACE` with a table rebuild both alone and in compound `ALTER`s; previously the single-operation case also under-reported the rebuild. Verified on MySQL 8.0.20, 8.0.28, 8.0.29 and 8.4.13 (#61)
- `ADD COLUMN` with a `DEFAULT (...)` that MySQL rejects was reported as a runnable COPY. Nondeterministic functions (`UUID()`, `UUID_SHORT()`, `RAND()` even with a seed, `RANDOM_BYTES()`, `SYSDATE()`, `USER()`, `CURRENT_USER`, `SESSION_USER()`, `SYSTEM_USER()`) fail with ERROR 1674 under any algorithm — even on an empty table and with binary logging off (only `binlog_format=STATEMENT` accepts them), so gh-ost and pt-osc fail too; functions never allowed in a default (`SLEEP()`, `VERSION()`, `LAST_INSERT_ID()`, `GET_LOCK()` and the other lock functions, `LOAD_FILE()`, `FOUND_ROWS()`, `ROW_COUNT()`, `BENCHMARK()`, ...) fail with ERROR 3770. dbsafe now flags these as DANGEROUS with the new method `REWRITE_REQUIRED`, drops online-tool commands and `--idempotent` output, and explains the rewrite. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#60)

## [0.6.5] - 2026-11-29

### Fixed
- `ADD COLUMN` with an expression default (`DEFAULT (...)`, e.g. `DEFAULT (JSON_OBJECT())`) was reported as `INSTANT` / SAFE with a suggested `ALGORITHM=INSTANT` DDL. MySQL rejects `INSTANT` and `INPLACE` for it and copies the whole table, blocking writes. It is now classified as `COPY` / `LOCK=SHARED` with a table rebuild and a warning explaining why. Applies to any parenthesized default, to every column of `ADD COLUMN (a ..., b ...)`, and to compound `ALTER`s. Verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (#59)

## [0.6.4] - 2026-07-16

### Fixed
- `ALTER TABLE ... ALGORITHM=X, LOCK=Y` broke analysis: the hint clauses were counted as extra sub-operations, misclassifying single-op statements as `MULTIPLE_OPS` with unknown (`OTHER`) operations. The parser now recognizes them as execution hints, exposing them as `RequestedAlgorithm`/`RequestedLock` (#57)
- Suggested DDL no longer duplicates `ALGORITHM`/`LOCK` clauses when the input statement already contains them
- gh-ost / pt-osc generated commands strip `ALGORITHM`/`LOCK` hints from the `--alter` spec

### Added
- Warning when an explicit `ALGORITHM=`/`LOCK=` request conflicts with what the operation supports (MySQL would reject it) or forces a more expensive mode than necessary

## [0.6.3] - 2026-03-11

### Fixed
- `--password` / `-p` flag value was silently ignored — only `DBSAFE_PASSWORD` env var worked. The password flag is now bound to viper like all other connection flags. Config file `connections.default.password` is also supported (#55)

## [0.6.2] - 2026-03-06

### Fixed
- Aurora MySQL Reader endpoint was incorrectly detected as Writer — now checks `innodb_read_only` instead of `read_only` to distinguish Writer from Reader (#54)

## [0.6.1] - 2026-03-06

### Fixed
- Aurora MySQL instances were detected as `Standalone (aws-rds)` instead of `Aurora Writer` / `Aurora Reader`. Real Aurora returns the MySQL compatibility version from `SELECT VERSION()` (e.g., `8.0.28`); the Aurora version string only appears in `@@basedir`. Detection now parses `mysql_aurora.X.Y.Z` from basedir as a fallback (#50, #51, #52)
- `EffectivePatch()` now uses the real MySQL compatibility patch from `VERSION()` (e.g., 28) when Aurora is detected via basedir, instead of the hardcoded conservative estimate of 23
- Version display now shows the MySQL compat patch when known (e.g., `8.0.28 (aurora-mysql 3.04.0)`)

## [0.6.0] - 2026-03-05

### Added
- Foreign key detail display: constraint names, local columns, cascade rules (ON DELETE/UPDATE), and inbound references from child tables are now shown in the output (#48)
- Specific rollback commands for all recognized DDL operations — `SHOW CREATE TABLE` is now a last resort only (#49):
  - Exact reverse SQL for: `ADD/DROP COLUMN`, `ADD/DROP INDEX`, `ADD/DROP PRIMARY KEY`, `ADD/DROP FOREIGN KEY`, `ADD CHECK`, `RENAME TABLE`, `RENAME INDEX`, `CREATE TABLE`, `SET/DROP DEFAULT`, `CHANGE AUTO_INCREMENT`, `ADD FULLTEXT/SPATIAL INDEX`
  - Metadata-driven reverse SQL for: `MODIFY COLUMN`, `CHANGE COLUMN`, `CHANGE ENGINE`, `CHANGE ROW_FORMAT` (uses live schema from `INFORMATION_SCHEMA`)
  - Targeted guidance for destructive/irreversible ops (`DROP PARTITION`, `TRUNCATE PARTITION`, `CONVERT CHARSET`)
  - "No rollback needed" for idempotent ops (`FORCE`, `OPTIMIZE TABLE`)
- Parser now extracts `NewTableName` (for `RENAME TABLE`) and `NewIndexName` (for `RENAME INDEX`) to enable reverse SQL generation

## [0.5.1] - 2026-02-25

### Added
- Suggested DDL: when an `ALTER TABLE` can run `INSTANT` or `INPLACE`, dbsafe now outputs the original statement with `, ALGORITHM=X, LOCK=Y;` appended — a ready-to-copy command shown in all four output formats (text, plain, json, markdown) (#45)

## [0.5.0] - 2026-02-25

### Added
- CHECK constraint warning: dbsafe now emits a validation query alongside the warning when `ADD CONSTRAINT ... CHECK` is used, so you can verify existing rows before applying the constraint

### Fixed
- `CHANGE COLUMN` rename-only (same type) now correctly reports `INSTANT` on MySQL ≥8.0.29 (was `INPLACE`; MySQL Bug#33175960)
- `DROP COLUMN` on indexed columns now correctly reports `INPLACE` on MySQL 8.0.29+
- ENUM/SET storage boundary edge cases in the DDL matrix corrected

### Changed
- Code modernization: `interface{}` → `any`, `strings.Cut`, removed obsolete loop variable captures (Go 1.22+)
- golangci-lint v2 config added; all lint issues resolved

## [0.4.0] - 2026-02-25

### Added
- `--idempotent` flag on the `plan` command: generates a disposable stored procedure that wraps the DDL in an `INFORMATION_SCHEMA` existence check, making it safe to re-run without error. Supported operations: `ADD/DROP/MODIFY/CHANGE COLUMN`, `ADD/DROP INDEX`, `ADD/DROP PRIMARY KEY`, `RENAME INDEX`, `ADD/DROP FOREIGN KEY`, `CHANGE ENGINE`, `RENAME TABLE`. Unsupported operations (compound `ALTER TABLE`, charset changes, partition ops, metadata-only ops) emit an explanatory warning instead (#41)
- Parser now extracts `IndexName` for `ADD CONSTRAINT` (FK constraint name) and `RENAME INDEX` (old index name) — previously always blank; required for FK/rename idempotency checks

## [0.3.6] - 2026-02-24

### Fixed
- `CHANGE COLUMN` / `MODIFY COLUMN` rename-only operations incorrectly reported `COPY` when `NOT NULL`, `DEFAULT`, or other column-level qualifiers were present in the column definition (false positive type-change detection). Now correctly reports `INPLACE`. Root cause: Vitess `ColumnType.Format()` includes column options in its output; the parser now strips these via `baseColumnTypeString()` so `NewColumnType` matches `INFORMATION_SCHEMA.COLUMNS.COLUMN_TYPE` format for accurate comparison (#39)

## [0.3.5] - 2026-02-24

### Fixed
- pt-online-schema-change generated command had empty `D=` in the DSN when the database was passed via `-d` flag instead of being embedded in the SQL; now correctly populated

## [0.3.4] - 2026-02-23

### Added
- `OPTIMIZE TABLE` classification: `INPLACE + rebuild` (equivalent to `ALTER TABLE ... FORCE`)
- `ALTER TABLESPACE ... RENAME TO` classification: `INPLACE`, metadata-only; warns when server version < 8.0.21
- `MODIFY COLUMN` charset change detection: warns when an explicit `CHARACTER SET` clause changes the column charset; classifies as `COPY + SHARED`
- `ParsedSQL.NewEngine` field: parser now extracts the target engine name from `ENGINE=` clauses, enabling same-engine detection
- 4 regression tests for issues #30, #31, #33–#38 added to `ddl_spec_test.go`

### Fixed
- `ADD PRIMARY KEY` on a table without a primary key was classified as `COPY`; now correctly `INPLACE + rebuild` per MySQL 8.0 Table 17.21 (#30). Exception: if any PK column is nullable in the live schema, `COPY` is preserved (MySQL must implicitly convert it to `NOT NULL`).
- `ADD COLUMN ... AUTO_INCREMENT` was classified as `COPY`; now correctly `INPLACE + SHARED lock + rebuild` (#31)
- `ADD STORED generated column` was classified as `INSTANT` (same as virtual); now correctly `COPY + SHARED lock + rebuild` — MySQL must rewrite all rows to compute stored values (#33)
- `DROP STORED generated column` was classified as `INSTANT`; now correctly `INPLACE + rebuild` (#33)
- `MODIFY COLUMN ... FIRST/AFTER` on a stored generated column was classified as `INPLACE`; now correctly `COPY` (#34). Virtual generated column reorder remains `INPLACE, no rebuild`.
- `ADD FOREIGN KEY` was classified as `INPLACE` regardless of `foreign_key_checks`; now correctly `COPY + SHARED` when `foreign_key_checks=ON` (the default) (#35). `INPLACE` is used only when `foreign_key_checks=OFF`.
- Multiple `STATS_*` options in a single `ALTER TABLE` (e.g. `STATS_PERSISTENT=0, STATS_SAMPLE_PAGES=20`) were classified as `COPY` via `MULTIPLE_OPS` fallback; now correctly `INPLACE` (#36)
- `ENGINE=InnoDB` on an InnoDB table (same-engine rebuild) was classified as `COPY`; now correctly `INPLACE + rebuild` — equivalent to `ALTER TABLE ... FORCE` (#37)
- `ALTER TABLE ... RENAME TO` was classified as `OTHER / COPY`; now correctly `INSTANT` — same as standalone `RENAME TABLE` (#38)

## [0.3.3] - 2026-02-23

### Added
- 8 new DDL operation classifications: `RENAME INDEX`, `ADD FULLTEXT INDEX`, `ADD SPATIAL INDEX`, `AUTO_INCREMENT =`, `ALTER TABLE FORCE`, `REORGANIZE PARTITION`, `REBUILD PARTITION`, `TRUNCATE PARTITION` — each with correct algorithm, lock, and rebuild flags across all supported MySQL version ranges
- `MODIFY COLUMN` sub-classification overrides using live schema metadata:
  - ENUM/SET append-at-end → `INSTANT` (metadata-only; new members appended after all existing ones preserve stored integer representation)
  - Column reorder (`MODIFY ... FIRST/AFTER`) with same base type → `INPLACE + rebuild`
  - Nullability change (`NULL ↔ NOT NULL`) with same base type → `INPLACE + rebuild`
- `ParsedSQL.NewColumnNullable *bool` field: parser now captures explicit `NULL`/`NOT NULL` on `MODIFY COLUMN` for nullability-change detection
- `MODIFY COLUMN` now detects `FIRST`/`AFTER` positioning (previously only `ADD COLUMN` set `IsFirstAfter`)
- Spec-driven test suite (`ddl_spec_test.go`): 21 test functions covering all new operations, ENUM append/reorder, column reorder, and nullability edge cases
- 15 new parser tests for new operations and nullable field extraction

### Fixed
- `REORGANIZE PARTITION` and `REBUILD PARTITION` lock level corrected to `SHARED` (`LockNone` was wrong — concurrent DML is blocked during these operations)
- `TRUNCATE PARTITION` lock level corrected to `EXCLUSIVE` (analogous to `TRUNCATE TABLE`)
- `ADD FULLTEXT INDEX` `RebuildsTable` corrected to `true` (conservative baseline — first FULLTEXT index rebuilds the table to add the hidden `FTS_DOC_ID` column)
- `AUTO_INCREMENT = N` was previously classified as `OtherDDL → COPY`; now correctly `INPLACE, LOCK=NONE`

## [0.3.2] - 2026-02-22

### Fixed
- `CONVERT TO CHARACTER SET` and `CHARACTER SET =` (table default) were incorrectly treated as the same operation and both classified as `COPY + SHARED lock`
  - `CHARACTER SET =` is now correctly classified as `INSTANT` / no lock — it only updates the table's default charset metadata; existing column data is not converted
  - `CONVERT TO CHARACTER SET` now applies WL#11605 logic using live table metadata: `COPY + SHARED` when any indexed string column exists (names the triggering columns in the output); `INPLACE + SHARED` otherwise, with a warning that writes are still blocked regardless
- `MODIFY COLUMN` VARCHAR extension is now classified as `INPLACE` (no lock, no rebuild) when the length prefix tier does not change (#19)
  - Expansion within the 1-byte prefix tier (max bytes/char × new length ≤ 255) or within the 2-byte tier both qualify
  - Crossing the 1→2 byte prefix boundary, or shrinking, still falls back to `COPY`
  - Charset-aware: uses the column's actual charset from `INFORMATION_SCHEMA` to compute byte widths (latin1=1, utf8mb3=3, utf8mb4=4, etc.)

### Changed
- Removed unverified claims about Cloud SQL and Azure MySQL compatibility from documentation

## [0.3.1] - 2026-02-23

### Fixed
- `CHANGE COLUMN` was incorrectly classified as `INSTANT` for MySQL 8.0.29+ and 8.4 LTS — `INSTANT` is never valid for this operation (#18)
- Rename-only `CHANGE COLUMN` (same data type) now correctly reports `INPLACE`; type-changing `CHANGE COLUMN` now correctly reports `COPY` with `SHARED` lock and table rebuild
- Added runtime type-comparison logic: dbsafe compares the existing column type (from `INFORMATION_SCHEMA`) against the new type in the SQL and upgrades to `COPY` when they differ, with a warning showing the detected change (e.g. `decimal(12,2) → decimal(14,4)`)

## [0.3.0] - 2026-02-22

### Added
- Cloud MySQL support: TLS (`--tls`, `--tls-ca` flags), Aurora MySQL auto-detection (topology `AuroraWriter`/`AuroraReader`, gh-ost replaced with pt-osc automatically), Amazon RDS detection via `basedir`
- Full-pipeline regression test suite: 26 end-to-end cases covering DDL/DML across all supported MySQL version ranges and topology types
- Parser tests for detail fields and previously uncovered branches (ADD/DROP PARTITION, ENGINE, ROW_FORMAT, ALTER COLUMN SET/DROP DEFAULT)

### Fixed
- Integration test containers on Apple Silicon:
  - `mysql-lts` (8.4): removed `tmpfs` (ioctl incompatibility with macOS Docker Desktop), added `test/mysql84.cnf` config mount to enable `mysql_native_password` for plain TCP auth
  - `pxc-node1`: removed `tmpfs` (permission denied on PXC init), added required `MYSQL_DATABASE`/`MYSQL_USER`/`MYSQL_PASSWORD` env vars and healthcheck, removed redundant bootstrap SQL volume
  - `waitForMySQL`: fixed connection leak — `defer db.Close()` inside a retry loop held up to 30 connections open until the function returned; now closes explicitly per iteration

### Changed
- `test/pxc-bootstrap.sql` replaced: was an empty directory (crashed PXC entrypoint), now a valid SQL file
- TESTING.md documents Apple Silicon container limitations (Percona no ARM64 image, PXC Galera flaky under Rosetta 2)

## [0.2.8] - 2026-02-21

### Fixed
- gh-ost is no longer suggested for tables with existing triggers; pt-online-schema-change (with `--preserve-triggers`) is recommended instead (#17)

## [0.2.7] - 2026-02-21

### Added
- Claude Code automations: `release` skill, `ddl-matrix-reviewer` agent, `go vet` PostToolUse hook

## [0.2.6] - 2026-02-21

### Added
- Demo environment: MySQL 8.0 pre-loaded with ~2.4M rows of e-commerce data (`docker-compose.demo.yml`, `scripts/demo-seed.sql`, `DEMO.md`)
- `make demo-up` / `make demo-down` targets for one-command demo setup
- `.gitignore` pattern for generated chunked SQL plan output files (`dbsafe-plan-*.sql`)

## [0.2.5] - 2026-02-21

### Fixed
- Unchecked error returns from `bufio.ReadString` in `config init` interactive prompts (`cmd/config.go`)
- Unchecked `rows.Scan` error in Group Replication member role detection (`internal/topology/detector.go`)
- Unchecked `rows.Scan` error in async replication lag detection (`internal/topology/detector.go`)

### Changed
- `interface{}` replaced with `any` in replication status scan slice (Go 1.18+ idiom)
- Removed unused `strings` import and `_ = strings.Join` workaround from `plain.go`
- Struct field alignment normalised across multiple files (gofmt)

---

## [0.2.4] - 2026-02-21

### Fixed
- `DROP PRIMARY KEY` was misclassified as `DROP INDEX` — now correctly identified as `DropPrimaryKey`
- `DROP FOREIGN KEY` was misclassified as `DROP INDEX` — now correctly identified as `DropForeignKey`
- `ADD PRIMARY KEY` was misclassified as `ADD INDEX` — now correctly identified as `AddPrimaryKey`

### Added
- DDL matrix entries for `ADD/DROP PRIMARY KEY`, `CHANGE ROW FORMAT`, `ADD/DROP PARTITION` — these operations now produce full recommendations instead of the worst-case fallback
- Parser classification for `ALTER COLUMN SET/DROP DEFAULT`, `ENGINE =`, `ROW_FORMAT =`, `ADD PARTITION`, `DROP PARTITION` (all previously fell through to `OtherDDL`)
- 14 new tests (9 parser + 5 analyzer) covering all newly classified operations

### Changed
- Singleton Vitess parser via `sync.Once` instead of per-call allocation
- README documents all supported DDL operations

---

## [0.2.3] - 2025-12-01

### Added
- `--version` flag to display the current binary version
- Output includes both gh-ost and pt-osc tool options for large DDL operations

---

## [0.2.2] - 2025-11-15

### Added
- `install.sh` one-liner install script with OS/arch auto-detection and checksum verification
- Disk space requirements included in DDL recommendations

---

## [0.2.1] - 2025-10-28

### Fixed
- `wsrep_cluster_size` STATUS query escaping in Galera/PXC detection
- `wsrep_on` variable lookup: falls back to `SHOW VARIABLES` when `SHOW GLOBAL VARIABLES` returns no rows
- `SHOW VARIABLES` prepared statement issue — now uses direct string formatting with escaping
- Integration test docker-compose compatibility for Apple Silicon (ARM64)

### Changed
- Comprehensive test suite with 85–97% coverage across all packages
- Integration test runner script (`scripts/run-integration-tests.sh`)

---

## [0.2.0] - 2025-10-01

### Fixed
- Affected rows calculation for DML statements with WHERE clause

### Added
- Comprehensive test coverage for production readiness
- Security hardening: SQL injection prevention, file permission checks, path traversal prevention

---

## [0.1.5] - 2025-09-15

### Fixed
- PXC detection: `wsrep_on` requires `SHOW VARIABLES` (not `SHOW GLOBAL VARIABLES`)

---

## [0.1.4] - 2025-09-10

### Fixed
- `--verbose` flag was not passed through to topology detection

### Changed
- "What It Analyzes" sections expanded by default in README

---

## [0.1.3] - 2025-09-05

### Fixed
- Operation/recommendation/rollback sections no longer shown for unparsable DDL
- Usage text suppressed on command errors

### Added
- Executable gh-ost and pt-osc command generation in recommendations
- Verbose debug logging for PXC detection

---

## [0.1.2] - 2025-08-20

### Added
- dbsafe logo SVG
- Apache 2.0 license
- Column validation to detect DDL failures before execution
- Syntax validation warning for unparsable DDL operations

### Fixed
- PXC cluster detection error handling
- Skip `CREATE USER` recommendation when connecting as root

---

## [0.1.1] - 2025-08-10

### Fixed
- Password flag (`-p`) handling
- Config file loading
- PXC topology detection

---

## [0.1.0] - 2025-08-01

### Added
- Initial release
- DDL analysis: INSTANT/INPLACE/COPY classification across MySQL 8.0 and 8.4 LTS
- DML analysis: DELETE/UPDATE/INSERT with WHERE clause detection and chunked script generation
- Topology detection: Galera/PXC, Group Replication, async replication, standalone
- Output formats: text, plain, JSON, markdown
- GoReleaser config and GitHub Actions release workflow

[0.3.1]: https://github.com/nethalo/dbsafe/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/nethalo/dbsafe/compare/v0.2.8...v0.3.0
[0.2.8]: https://github.com/nethalo/dbsafe/compare/v0.2.7...v0.2.8
[0.2.7]: https://github.com/nethalo/dbsafe/compare/v0.2.6...v0.2.7
[0.2.6]: https://github.com/nethalo/dbsafe/compare/v0.2.5...v0.2.6
[0.2.5]: https://github.com/nethalo/dbsafe/compare/v0.2.4...v0.2.5
[0.2.4]: https://github.com/nethalo/dbsafe/compare/v0.2.3...v0.2.4
[0.2.3]: https://github.com/nethalo/dbsafe/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/nethalo/dbsafe/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/nethalo/dbsafe/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/nethalo/dbsafe/compare/v0.1.5...v0.2.0
[0.1.5]: https://github.com/nethalo/dbsafe/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/nethalo/dbsafe/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/nethalo/dbsafe/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/nethalo/dbsafe/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/nethalo/dbsafe/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/nethalo/dbsafe/releases/tag/v0.1.0
