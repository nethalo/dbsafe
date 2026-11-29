package analyzer

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/nethalo/dbsafe/internal/mysql"
	"github.com/nethalo/dbsafe/internal/parser"
	"github.com/nethalo/dbsafe/internal/topology"
)

// RiskLevel classifies the overall risk of an operation.
type RiskLevel string

const (
	RiskSafe      RiskLevel = "SAFE"
	RiskCaution   RiskLevel = "CAUTION"
	RiskDangerous RiskLevel = "DANGEROUS"
)

// ghostPreferredRationale explains why gh-ost is the primary recommendation
// when both tools are viable (non-Galera topologies).
const ghostPreferredRationale = "gh-ost (recommended): copies via binlog streaming — no triggers on the production " +
	"table, supports pause/resume without restarting, provides sub-second lag throttling, and allows a " +
	"testable cutover before committing.\n" +
	"pt-online-schema-change: proven trigger-based alternative; simpler setup, no binlog requirements."

// ptOSCOnlyRationale explains why gh-ost cannot be used on Galera/PXC.
const ptOSCOnlyRationale = "gh-ost is NOT compatible with Galera/PXC: it relies on binlog streaming which " +
	"conflicts with Galera's writeset replication and will corrupt the cluster. " +
	"pt-online-schema-change uses triggers that replicate correctly across all Galera nodes."

// ptOSCTriggerRationale explains why gh-ost cannot be used when the table has existing triggers.
const ptOSCTriggerRationale = "gh-ost cannot operate on tables with existing triggers: it creates a shadow " +
	"table and uses binlog streaming to replay changes, but triggers on the original table would also fire " +
	"during the shadow table population, causing data corruption or errors. " +
	"pt-online-schema-change supports --preserve-triggers to safely migrate tables that have triggers."

// ptOSCRenameColumnRationale explains why gh-ost cannot run an ALTER with RENAME COLUMN.
const ptOSCRenameColumnRationale = "gh-ost only detects column renames written as CHANGE COLUMN old new <type>; " +
	"with RENAME COLUMN it copies only the columns whose names match, so the renamed column would be " +
	"left empty (NULL or its default) without an error. pt-online-schema-change handles RENAME COLUMN."

// ptOSCForeignKeyRationale explains why gh-ost cannot be used on tables with foreign keys.
const ptOSCForeignKeyRationale = "gh-ost cannot operate on tables that have foreign key constraints " +
	"(either as a child or parent table). It creates a shadow table and performs an atomic rename at " +
	"cutover, which breaks FK relationships. " +
	"pt-online-schema-change supports --alter-foreign-keys-method to safely handle FK tables."

// auroraGhostRationale explains why gh-ost cannot be used on Aurora MySQL.
const auroraGhostRationale = "gh-ost is NOT compatible with Aurora MySQL: Aurora uses storage-layer " +
	"replication instead of MySQL binary log replication. gh-ost relies on reading the binary log stream " +
	"which is not accessible on Aurora. Use pt-online-schema-change instead."

// ExecutionMethod is what dbsafe recommends.
type ExecutionMethod string

const (
	ExecDirect  ExecutionMethod = "DIRECT"
	ExecGhost   ExecutionMethod = "GH-OST"
	ExecPtOSC   ExecutionMethod = "PT-ONLINE-SCHEMA-CHANGE"
	ExecChunked ExecutionMethod = "CHUNKED"
	ExecRSU     ExecutionMethod = "RSU" // Rolling Schema Upgrade (Galera)
	// ExecRewrite means the statement cannot run as written (MySQL rejects it) and must be
	// rewritten first; no tool or direct execution is recommended.
	ExecRewrite ExecutionMethod = "REWRITE_REQUIRED"
)

// ConnectionInfo holds non-sensitive connection details for command generation.
type ConnectionInfo struct {
	Host     string
	Port     int
	User     string
	Socket   string
	Database string
}

// Input holds everything the analyzer needs.
type Input struct {
	Parsed        *parser.ParsedSQL
	Meta          *mysql.TableMetadata
	Topo          *topology.Info
	Version       mysql.ServerVersion
	ChunkSize     int
	Connection    *ConnectionInfo // Optional: for generating executable commands
	EstimatedRows int64           // EXPLAIN-based row estimate for DML

	// ForeignKeyChecksDisabled reflects the server's foreign_key_checks variable at analysis
	// time. Zero value (false) means checks are ON — the safe default that requires COPY for
	// ADD FOREIGN KEY. Set to true only when the server reports foreign_key_checks=OFF.
	ForeignKeyChecksDisabled bool
}

// SubOpResult holds the per-sub-operation classification for a multi-op ALTER TABLE.
type SubOpResult struct {
	Op             parser.DDLOperation
	Classification DDLClassification
}

// Result holds the complete analysis output.
type Result struct {
	// Metadata
	Statement     string
	StatementType parser.StatementType
	Database      string
	Table         string
	TableMeta     *mysql.TableMetadata
	Topology      *topology.Info
	Version       mysql.ServerVersion
	AnalyzedAt    time.Time

	// DDL-specific
	DDLOp          parser.DDLOperation
	Classification DDLClassification
	SubOpResults   []SubOpResult // per-sub-op classification breakdown (multi-op only)

	// DML-specific
	DMLOp        parser.DMLOperation
	AffectedRows int64
	AffectedPct  float64
	HasWhere     bool
	WriteSetSize int64 // estimated bytes for write-set

	// Recommendation
	Risk                        RiskLevel
	Method                      ExecutionMethod
	AlternativeMethod           ExecutionMethod // set when both gh-ost and pt-osc are viable
	Recommendation              string
	ExecutionCommand            string // Generated command for primary method
	AlternativeExecutionCommand string // Generated command for alternative method
	MethodRationale             string // Explains why primary is preferred (or why alternative is excluded)
	Warnings                    []string
	ClusterWarnings             []string
	DiskEstimate                *DiskSpaceEstimate

	// Rollback
	RollbackSQL     string
	RollbackNotes   string
	RollbackOptions []RollbackOption

	// DML script generation
	GeneratedScript string
	ScriptPath      string
	ChunkSize       int
	ChunkCount      int64

	// Idempotent stored procedure (when --idempotent is set)
	IdempotentSP string

	// OptimizedDDL is the original ALTER TABLE with an explicit ALGORITHM hint (plus LOCK for
	// INPLACE; MySQL rejects any LOCK other than DEFAULT with INSTANT) appended,
	// ready to copy-paste. Only set for ALTER TABLE with INSTANT or INPLACE algorithm.
	OptimizedDDL string
}

// RollbackOption describes one way to undo the operation.
type RollbackOption struct {
	Label       string
	SQL         string
	Description string
}

// DiskSpaceEstimate describes how much additional disk space an operation will need.
type DiskSpaceEstimate struct {
	RequiredBytes int64
	RequiredHuman string
	Reason        string
}

// Analyze runs the full analysis pipeline.
func Analyze(input Input) *Result {
	result := &Result{
		Statement:     input.Parsed.RawSQL,
		StatementType: input.Parsed.Type,
		Database:      input.Parsed.Database,
		Table:         input.Parsed.Table,
		TableMeta:     input.Meta,
		Topology:      input.Topo,
		Version:       input.Version,
		AnalyzedAt:    time.Now(),
		ChunkSize:     input.ChunkSize,
	}

	if result.Database == "" {
		result.Database = input.Meta.Database
	}

	switch input.Parsed.Type {
	case parser.DDL:
		analyzeDDL(input, result)
	case parser.DML:
		analyzeDML(input, result)
	}

	// Apply topology-specific warnings
	applyTopologyWarnings(input, result)

	// Compute disk space estimate after method is finalized (topology may override ExecGhost → ExecPtOSC)
	if result.StatementType == parser.DDL {
		result.DiskEstimate = estimateDiskSpace(input, result)
	}

	return result
}

func analyzeDDL(input Input, result *Result) {
	result.DDLOp = input.Parsed.DDLOp

	// Warn if operation couldn't be fully parsed
	if input.Parsed.DDLOp == parser.OtherDDL {
		result.Warnings = append(result.Warnings,
			"⚠️  DDL operation could not be fully parsed. This may indicate a syntax error or unsupported operation.",
			"Please verify the SQL syntax manually before execution.",
		)
		result.Risk = RiskDangerous
	}

	// Validate column existence before proceeding
	validateColumnOperation(input, result)

	// Classify using the DDL matrix
	// Use EffectivePatch() so Aurora 8.0 is treated as MySQL 8.0.23 for algorithm selection.
	v := input.Version
	result.Classification = ClassifyDDLWithContext(input.Parsed, v.Major, v.Minor, v.EffectivePatch())

	// For CONVERT TO CHARACTER SET: refine the COPY baseline from the matrix using live
	// table metadata. Per WL#11605, COPY is required when any indexed string column exists;
	// INPLACE is sufficient otherwise — but SHARED lock always applies regardless.
	if input.Parsed.DDLOp == parser.ConvertCharset {
		applyConvertCharsetClassification(input, result)
	}

	// For CHANGE COLUMN: check if the data type is actually changing.
	// The matrix baseline is INSTANT (≥8.0.29) or INPLACE (older) for rename-only.
	// If the type changes, COPY is required regardless of version.
	if input.Parsed.DDLOp == parser.ChangeColumn && input.Parsed.NewColumnType != "" {
		if oldType := findColumnType(input.Meta.Columns, input.Parsed.OldColumnName); oldType != "" {
			if normalizeColumnType(oldType) != normalizeColumnType(input.Parsed.NewColumnType) {
				result.Classification = DDLClassification{
					Algorithm:     AlgoCopy,
					Lock:          LockShared,
					RebuildsTable: true,
					Notes:         "Data type change requires COPY algorithm with SHARED lock. Reads allowed, writes blocked during rebuild.",
				}
				result.Warnings = append(result.Warnings, fmt.Sprintf(
					"Column '%s' type change detected: %s → %s. COPY algorithm required.",
					input.Parsed.OldColumnName, oldType, input.Parsed.NewColumnType,
				))
			}
		}
	}
	if input.Parsed.DDLOp == parser.ChangeColumn && !strings.EqualFold(input.Parsed.OldColumnName, input.Parsed.NewColumnName) {
		result.Classification = inboundFKBlocksInstantRename(result.Classification, input.Parsed.OldColumnName, input.Meta)
	}

	// For MODIFY COLUMN: apply sub-type classification overrides in priority order.
	// These overrides refine the COPY baseline from the matrix using live schema metadata.
	if input.Parsed.DDLOp == parser.ModifyColumn && input.Parsed.NewColumnType != "" {
		oldType := findColumnType(input.Meta.Columns, input.Parsed.ColumnName)
		if oldType != "" {
			charset := findColumnCharset(input.Meta.Columns, input.Parsed.ColumnName)

			// Check for an explicit charset change: always requires COPY.
			// (The COPY baseline from the matrix already applies; we add a specific warning.)
			if input.Parsed.NewColumnCharset != "" && charset != "" &&
				!strings.EqualFold(charset, input.Parsed.NewColumnCharset) {
				result.Warnings = append(result.Warnings, fmt.Sprintf(
					"Column '%s' charset change detected: %s → %s. COPY with SHARED lock required.",
					input.Parsed.ColumnName, charset, input.Parsed.NewColumnCharset,
				))
			} else {
				// No charset change (or charset is the same / not specified): try INPLACE optimizations.
				// NewColumnType is already the base data type (no NULL/DEFAULT options).

				// Priority 1: ENUM/SET append-at-end → INSTANT (metadata-only).
				if cls, ok := classifyModifyColumnEnum(oldType, input.Parsed.NewColumnType); ok {
					result.Classification = cls
				} else if cls, ok := classifyModifyColumnVarchar(oldType, input.Parsed.NewColumnType, charset); ok {
					// Priority 2: VARCHAR extension within same length-prefix tier → INPLACE, no rebuild.
					result.Classification = cls
				}
			}
		}
	}

	// For ALTER TABLESPACE RENAME: warn if the server version is too old (introduced in 8.0.21).
	if input.Parsed.DDLOp == parser.AlterTablespace {
		vr := classifyVersion(v.Major, v.Minor, v.EffectivePatch())
		if vr == V8_0_Early || (vr == V8_0_Instant && v.EffectivePatch() < 21) {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("ALTER TABLESPACE ... RENAME TO requires MySQL 8.0.21+. Your version (%s) will reject this statement with a syntax error.", v.String()),
			)
			result.Risk = RiskDangerous
		}
	}

	// For TABLE ENCRYPTION: warn that keyring plugin must be configured.
	// dbsafe cannot verify plugin presence from a read-only connection, so this is informational.
	if input.Parsed.DDLOp == parser.TableEncryption {
		result.Warnings = append(result.Warnings,
			"Requires keyring plugin (keyring_file, keyring_vault, or component_keyring_*). Operation will fail if keyring is not configured.",
		)
	}

	// For ENGINE= same-engine (e.g. ENGINE=InnoDB on an InnoDB table): MySQL treats this as a
	// null ALTER TABLE operation — identical to ALTER TABLE ... FORCE. The table is rebuilt
	// INPLACE to reclaim fragmentation and reset TOTAL_ROW_VERSIONS. The matrix baseline for
	// ChangeEngine is COPY (cross-engine conversion); override to INPLACE+rebuild when the
	// target engine matches the current engine.
	if input.Parsed.DDLOp == parser.ChangeEngine &&
		input.Parsed.NewEngine != "" &&
		input.Meta != nil &&
		strings.EqualFold(input.Parsed.NewEngine, input.Meta.Engine) {
		result.Classification = DDLClassification{
			Algorithm:     AlgoInplace,
			Lock:          LockNone,
			RebuildsTable: true,
			Notes:         "ENGINE=<same engine>: equivalent to ALTER TABLE ... FORCE. INPLACE rebuild to reclaim fragmentation. Concurrent DML allowed.",
		}
	}

	// For ADD FOREIGN KEY: the matrix baseline (INPLACE+NONE) applies only when
	// foreign_key_checks=OFF. With the default foreign_key_checks=ON, MySQL must validate all
	// existing rows against the new constraint, which requires COPY+SHARED (no concurrent writes).
	// Zero value of ForeignKeyChecksDisabled is false, so the safe COPY path is the default.
	if input.Parsed.DDLOp == parser.AddForeignKey && !input.ForeignKeyChecksDisabled {
		result.Classification = DDLClassification{
			Algorithm:     AlgoCopy,
			Lock:          LockShared,
			RebuildsTable: true, // COPY always builds a new table
			Notes:         "ADD FOREIGN KEY with foreign_key_checks=ON requires COPY algorithm. MySQL must validate all existing rows against the constraint. Set foreign_key_checks=OFF before the ALTER to use INPLACE.",
		}
		result.Warnings = append(result.Warnings,
			"foreign_key_checks=ON: COPY algorithm required for ADD FOREIGN KEY. All existing rows will be validated against the new constraint, blocking concurrent writes.",
		)
	}

	// For ADD PRIMARY KEY: the matrix baseline is INPLACE+rebuild, but if any PK column is
	// nullable in the live schema, MySQL must convert it to NOT NULL first, requiring COPY.
	if input.Parsed.DDLOp == parser.AddPrimaryKey && len(input.Parsed.IndexColumns) > 0 {
		for _, colName := range input.Parsed.IndexColumns {
			for _, col := range input.Meta.Columns {
				if strings.EqualFold(col.Name, colName) && col.Nullable {
					result.Classification = DDLClassification{
						Algorithm:     AlgoCopy,
						Lock:          LockShared,
						RebuildsTable: true,
						Notes:         "Nullable PK column requires COPY: MySQL must implicitly convert the column from NULL to NOT NULL during the rebuild.",
					}
					result.Warnings = append(result.Warnings, fmt.Sprintf(
						"Column '%s' is nullable: ADD PRIMARY KEY on a nullable column requires COPY algorithm (MySQL must enforce NOT NULL).",
						colName,
					))
					break
				}
			}
			if result.Classification.Algorithm == AlgoCopy {
				break
			}
		}
	}

	// For ADD UNIQUE KEY or ADD PRIMARY KEY: suggest a pre-flight duplicate-check query.
	// If duplicates exist, the ALTER will fail with "Duplicate entry". Running the SELECT
	// lets the user discover and resolve duplicates before attempting the ALTER.
	if (input.Parsed.DDLOp == parser.AddPrimaryKey || (input.Parsed.DDLOp == parser.AddIndex && input.Parsed.IsUniqueIndex)) &&
		len(input.Parsed.IndexColumns) > 0 {
		cols := strings.Join(input.Parsed.IndexColumns, ", ")
		result.Warnings = append(result.Warnings, fmt.Sprintf(
			"This ALTER will fail if duplicates exist. Verify with:\n  SELECT %s, COUNT(*) cnt FROM %s GROUP BY %s HAVING cnt > 1 LIMIT 5;",
			cols, input.Parsed.Table, cols,
		))
	}

	// For ADD CONSTRAINT ... CHECK: suggest a pre-flight validation query.
	// If any existing row violates the check expression, the ALTER will fail.
	if input.Parsed.DDLOp == parser.AddCheckConstraint && input.Parsed.CheckExpr != "" {
		result.Warnings = append(result.Warnings, fmt.Sprintf(
			"This ALTER will fail if any row violates the check constraint. Verify with:\n  SELECT * FROM %s WHERE NOT (%s) LIMIT 5;",
			input.Parsed.Table, input.Parsed.CheckExpr,
		))
	}

	// For ADD COLUMN with AUTO_INCREMENT: requires INPLACE with SHARED lock minimum and
	// full table rebuild. Concurrent DML is not permitted (MySQL 8.0 Table 17.18).
	if input.Parsed.DDLOp == parser.AddColumn && input.Parsed.HasAutoIncrement {
		result.Classification = DDLClassification{
			Algorithm:     AlgoInplace,
			Lock:          LockShared,
			RebuildsTable: true,
			Notes:         "ADD COLUMN with AUTO_INCREMENT: INPLACE with SHARED lock minimum. Concurrent DML not permitted. Full table rebuild required.",
		}
		result.Warnings = append(result.Warnings,
			"AUTO_INCREMENT column: INPLACE with LOCK=SHARED required. Concurrent DML (writes) are blocked during the rebuild.",
		)
	}

	// For ADD COLUMN with an expression default (DEFAULT (...)): MySQL rejects INSTANT and
	// INPLACE (ER_ALTER_OPERATION_NOT_SUPPORTED) and only COPY works (issue #59, MySQL bug
	// #112153). Verified on 8.0.28, 8.0.46 and 8.4.13.
	if input.Parsed.DDLOp == parser.AddColumn && input.Parsed.HasDefaultExpr {
		result.Classification = defaultExprClassification()
		result.Warnings = append(result.Warnings, defaultExprWarning)
	}

	// For ADD STORED generated column: always requires COPY with SHARED lock.
	// MySQL must rewrite all rows to compute and store the generated values.
	// ADD VIRTUAL generated column is already INSTANT from the matrix.
	if input.Parsed.DDLOp == parser.AddColumn && input.Parsed.IsGeneratedStored {
		result.Classification = DDLClassification{
			Algorithm:     AlgoCopy,
			Lock:          LockShared,
			RebuildsTable: true,
			Notes:         "ADD STORED generated column requires COPY algorithm. MySQL must rewrite all rows to compute and store the generated values. Concurrent writes blocked.",
		}
		result.Warnings = append(result.Warnings,
			"STORED generated column: COPY with LOCK=SHARED required. All rows must be rewritten to compute stored values. Concurrent writes are blocked.",
		)
	}

	// For DROP STORED generated column: always INPLACE with table rebuild.
	// MySQL must rewrite all rows to remove the stored values, but allows concurrent DML.
	// DROP VIRTUAL generated column uses the matrix baseline (INSTANT on 8.0.29+).
	if input.Parsed.DDLOp == parser.DropColumn {
		for _, col := range input.Meta.Columns {
			if strings.EqualFold(col.Name, input.Parsed.ColumnName) && col.IsStoredGenerated {
				result.Classification = DDLClassification{
					Algorithm:     AlgoInplace,
					Lock:          LockNone,
					RebuildsTable: true,
					Notes:         "DROP STORED generated column: INPLACE with table rebuild. MySQL rewrites all rows to remove the stored values. Concurrent DML allowed.",
				}
				break
			}
			// VIRTUAL generated column: nothing is stored, so where DROP COLUMN is not INSTANT
			// (before 8.0.29) it runs INPLACE without a rebuild (verified on 8.0.28).
			if strings.EqualFold(col.Name, input.Parsed.ColumnName) && col.IsVirtualGenerated &&
				result.Classification.Algorithm != AlgoInstant {
				result.Classification = DDLClassification{
					Algorithm:     AlgoInplace,
					Lock:          LockNone,
					RebuildsTable: false,
					Notes:         "DROP VIRTUAL generated column: INPLACE, metadata-only (no stored values to remove).",
				}
				break
			}
		}

		// On 8.0.29+ the matrix baseline is INSTANT for DROP COLUMN, but MySQL cannot
		// use INSTANT when the column participates in any index — it falls back to INPLACE
		// with a full table rebuild. Check all indexes for the dropped column name.
		if result.Classification.Algorithm == AlgoInstant {
			found := false
			for _, idx := range input.Meta.Indexes {
				if found {
					break
				}
				for _, idxCol := range idx.Columns {
					if strings.EqualFold(idxCol, input.Parsed.ColumnName) {
						result.Classification = DDLClassification{
							Algorithm:     AlgoInplace,
							Lock:          LockNone,
							RebuildsTable: true,
							Notes: fmt.Sprintf(
								"DROP COLUMN on indexed column: INPLACE with table rebuild. Column '%s' is part of index '%s'; MySQL cannot use INSTANT for indexed columns. Concurrent DML allowed.",
								input.Parsed.ColumnName, idx.Name),
						}
						result.Warnings = append(result.Warnings, fmt.Sprintf(
							"Column '%s' is part of index '%s'. Consider dropping the index first if you want a faster operation.",
							input.Parsed.ColumnName, idx.Name))
						found = true
						break
					}
				}
			}
		}
	}

	// For MULTIPLE_OPS: classify each sub-operation individually with live-metadata
	// refinements and return the most restrictive combined result.
	if input.Parsed.DDLOp == parser.MultipleOps && len(input.Parsed.SubOperations) > 0 {
		var subOpWarnings []string
		result.Classification, result.SubOpResults, subOpWarnings = aggregateMultipleOps(
			input.Parsed.SubOperations, input.Meta, input.ForeignKeyChecksDisabled, v,
		)
		result.Warnings = append(result.Warnings, subOpWarnings...)
	}

	// For MODIFY/CHANGE COLUMN: nullability change (NULL ↔ NOT NULL) with same base type →
	// INPLACE rebuild (CHANGE verified on 8.0.28, 8.0.46, 8.4.13, issue #79).
	// The FIRST/AFTER reorder rule is applied after this block (see applyColumnReorder).
	if p := input.Parsed; p.DDLOp == parser.ModifyColumn || p.DDLOp == parser.ChangeColumn {
		col := p.ColumnName
		if p.DDLOp == parser.ChangeColumn {
			col = p.OldColumnName
		}
		if nullabilityChangeRebuilds(input.Meta, col, p.NewColumnType, p.NewColumnNullable) {
			result.Classification = nullabilityChangeClassification()
		}
	}
	if input.Parsed.DDLOp == parser.AddFulltextIndex {
		result.Classification = subsequentFulltextIndex(result.Classification, input.Meta)
	}

	if input.Parsed.DDLOp == parser.RenameColumn {
		result.Classification = refineRenameColumn(result.Classification, input.Parsed.OldColumnName, input.Meta, v)
	}

	// MODIFY/CHANGE ... FIRST/AFTER: moving a column is never INSTANT and always rebuilds
	// (issue #65). Applied last among the column-change refinements so a cheaper type
	// change (VARCHAR extension, ENUM append, rename) cannot hide the reorder.
	if (input.Parsed.DDLOp == parser.ModifyColumn || input.Parsed.DDLOp == parser.ChangeColumn) && input.Parsed.IsFirstAfter {
		p := input.Parsed
		result.Classification = applyColumnReorder(result.Classification, parser.SubOperation{
			Op: p.DDLOp, ColumnName: p.ColumnName, OldColumnName: p.OldColumnName,
			NewColumnType: p.NewColumnType, NewColumnCharset: p.NewColumnCharset,
			NewColumnCollation: p.NewColumnCollation, NewColumnBinary: p.NewColumnBinary,
			HasAutoIncrement:  p.HasAutoIncrement,
			IsGeneratedColumn: p.IsGeneratedColumn, IsGeneratedStored: p.IsGeneratedStored,
		}, input.Meta)
	}

	// VIRTUAL generated columns force COPY in some INPLACE statements (issue #73).
	if cls, warn := applyVirtualColumnRules(result.Classification, input.Parsed.SubOperations, input.Meta, v); warn != "" {
		result.Classification = cls
		result.Warnings = append(result.Warnings, warn)
		alignForcedSubOps(cls, result.SubOpResults, "a VIRTUAL column change")
	}
	// FULLTEXT / SPATIAL indexes change how the table can be rebuilt (issue #79).
	if cls, warn := applyIndexTypeRules(result.Classification, input.Parsed.SubOperations, input.Meta); warn != "" {
		result.Classification = cls
		result.Warnings = append(result.Warnings, warn)
		alignForcedSubOps(cls, result.SubOpResults, "a FULLTEXT/SPATIAL index")
	}

	// ADD COLUMN ... DEFAULT (UUID()) and similar: MySQL rejects the statement outright
	// (issue #60). Flag it before risk/method are derived so DANGEROUS is preserved.
	unsafeFn := firstUnsafeDefaultFunc(input.Parsed.SubOperations)
	if unsafeFn != "" {
		result.Risk = RiskDangerous
		// The "copies the whole table" warning would contradict "MySQL rejects it": drop it.
		kept := result.Warnings[:0]
		for _, w := range result.Warnings {
			if w != defaultExprWarning {
				kept = append(kept, w)
			}
		}
		result.Warnings = append(kept, unsafeDefaultWarning(unsafeFn))
	}

	// An explicit, valid but more expensive ALGORITHM= (or stricter LOCK=) in the statement
	// is what MySQL runs (issue #72): risk, method and disk estimate follow it. The natural
	// classification is kept for the suggested DDL and the "more expensive" warning.
	natural := result.Classification
	requestRejected := false
	if unsafeFn == "" {
		runs := applyRequestedAlgorithmLock(natural, input.Parsed, input.Meta)
		// ALGORITHM=INPLACE skips INSTANT; where a VIRTUAL column rule applies, INPLACE is
		// rejected (ERROR 1846, issue #73): nothing runs, so keep the natural verdict.
		if runs.Algorithm == AlgoInplace && natural.Algorithm == AlgoInstant {
			if vc, w := applyVirtualColumnRules(runs, input.Parsed.SubOperations, input.Meta, v); w != "" && vc.Algorithm != AlgoCopy {
				runs.Lock = vc.Lock // the same INPLACE, with the lock the VIRTUAL index needs
				result.Warnings = append(result.Warnings, w)
			} else if w != "" {
				requestRejected = true
				runs = natural
				result.Warnings = append(result.Warnings,
					"Requested ALGORITHM=INPLACE is not supported for this statement: "+w+" MySQL will reject this statement with ERROR 1846. Remove ALGORITHM=INPLACE (it runs INSTANT without it).")
			}
		}
		// A requested INPLACE that rebuilds a table with a SPATIAL index blocks writes (#79).
		if tableHasIndexType(input.Meta, "SPATIAL") && runs.Algorithm == AlgoInplace && runs.RebuildsTable &&
			lockCost(string(runs.Lock)) < lockCost(string(LockShared)) {
			runs.Lock = LockShared
			result.Warnings = append(result.Warnings, spatialRebuildWarning)
		}
		result.Classification = runs
		if result.Classification.Algorithm != natural.Algorithm || result.Classification.Lock != natural.Lock {
			alignRequestedSubOps(result.Classification, input.Parsed.SubOperations, result.SubOpResults, input.Meta)
		}
	}

	// Determine risk and method based on algorithm
	// Note: Column validation may have already set Risk to RiskDangerous, which we preserve
	switch result.Classification.Algorithm {
	case AlgoInstant:
		if result.Risk != RiskDangerous {
			result.Risk = RiskSafe
		}
		result.Method = ExecDirect
		if result.Risk != RiskDangerous {
			result.Recommendation = fmt.Sprintf(
				"This operation uses INSTANT algorithm in MySQL %s. No table rebuild, no lock, no replication impact. Execute directly.",
				v.String(),
			)
		}

	case AlgoInplace:
		if result.Classification.Lock == LockNone {
			if input.Meta.TotalSize() > 10*1024*1024*1024 { // > 10 GB
				if result.Risk != RiskDangerous {
					result.Risk = RiskCaution
					result.Recommendation = "INPLACE with no lock, but table is large. I/O impact during index build. Consider scheduling during low-traffic window."
				}
			} else {
				if result.Risk != RiskDangerous {
					result.Risk = RiskSafe
					result.Recommendation = "INPLACE with no lock. Concurrent DML allowed. Safe to run directly."
				}
			}
			result.Method = ExecDirect
		} else {
			// INPLACE with lock (SHARED or EXCLUSIVE)
			// Both gh-ost and pt-osc can avoid the lock by copying the table online.
			// gh-ost is preferred for non-Galera; applyGaleraWarnings() will override
			// to pt-osc (and clear the alternative) if the topology is Galera.
			if input.Meta.TotalSize() > 1*1024*1024*1024 { // > 1 GB
				if result.Risk != RiskDangerous {
					result.Risk = RiskDangerous
				}
				result.Method = ExecGhost
				result.AlternativeMethod = ExecPtOSC
				result.MethodRationale = ghostPreferredRationale
				if result.Risk == RiskDangerous && result.Recommendation == "" {
					result.Recommendation = fmt.Sprintf("INPLACE with %s lock on a large table. Use an online schema change tool to avoid %s.",
						result.Classification.Lock, blockedByLock(result.Classification.Lock))
				}
			} else {
				if result.Risk != RiskDangerous {
					result.Risk = RiskCaution
					result.Recommendation = fmt.Sprintf("INPLACE with %s lock: %s. Table is small enough for direct execution during low-traffic window.",
						result.Classification.Lock, lockEffect(result.Classification.Lock))
				}
				result.Method = ExecDirect
			}
		}

	case AlgoCopy:
		if input.Meta.TotalSize() > 1*1024*1024*1024 { // > 1 GB
			if result.Risk != RiskDangerous {
				result.Risk = RiskDangerous
			}
			// gh-ost vs pt-online-schema-change decision:
			//
			// gh-ost is preferred for non-Galera topologies because:
			// - No triggers: Uses binlog streaming instead of triggers, avoiding overhead on production table
			// - Pausable/resumable: Can pause and resume without starting over
			// - Better throttling: Sub-second lag detection, more granular control
			// - Testable cutover: Can test the table swap before actually doing it
			//
			// However, gh-ost is incompatible with Galera/PXC because it relies on binlog
			// streaming which conflicts with Galera's writeset replication. In Galera clusters,
			// we must use pt-online-schema-change (which uses triggers that replicate correctly).
			if input.Topo.Type == topology.Galera {
				result.Method = ExecPtOSC
				result.MethodRationale = ptOSCOnlyRationale
				if result.Recommendation == "" {
					result.Recommendation = "COPY algorithm on a large table in Galera/PXC. Use pt-online-schema-change with --max-flow-ctl."
				}
			} else {
				result.Method = ExecGhost
				result.AlternativeMethod = ExecPtOSC
				result.MethodRationale = ghostPreferredRationale
				if result.Recommendation == "" {
					result.Recommendation = fmt.Sprintf("COPY algorithm on a large table. Use an online schema change tool to avoid %s.", blockedByLock(result.Classification.Lock))
				}
			}
		} else {
			if result.Risk != RiskDangerous {
				result.Risk = RiskCaution
				result.Recommendation = fmt.Sprintf("COPY algorithm rebuilds the table (%s). Table is small enough for direct execution during low-traffic window.", lockEffect(result.Classification.Lock))
			}
			result.Method = ExecDirect
		}
	}

	// A needless ALGORITHM= request: say first that removing it is the cheapest fix.
	if result.Classification.Algorithm != natural.Algorithm && unsafeFn == "" && result.Recommendation != "" {
		result.Recommendation = fmt.Sprintf("Remove ALGORITHM=%s: without it this runs ALGORITHM=%s. As written: %s",
			result.Classification.Algorithm, natural.Algorithm, result.Recommendation)
	}

	// gh-ost cannot operate on tables with triggers: its shadow table approach causes triggers
	// on the original table to fire during population, leading to data corruption or errors.
	// Override to pt-osc (with --preserve-triggers) when triggers are present.
	if result.Method == ExecGhost && len(input.Meta.Triggers) > 0 {
		result.Method = ExecPtOSC
		result.AlternativeMethod = ""
		result.MethodRationale = ptOSCTriggerRationale
	}

	// gh-ost does not recognize RENAME COLUMN and would silently leave the renamed column empty.
	if result.Method == ExecGhost && hasSubOp(input.Parsed, parser.RenameColumn) {
		result.Method = ExecPtOSC
		result.AlternativeMethod = ""
		result.MethodRationale = ptOSCRenameColumnRationale
	}

	// gh-ost cannot operate on tables with foreign key constraints (child or parent side).
	// The atomic rename at cutover breaks FK relationships. Override to pt-osc.
	if result.Method == ExecGhost && (len(input.Meta.ForeignKeys) > 0 || len(input.Meta.InboundForeignKeys) > 0) {
		result.Method = ExecPtOSC
		result.AlternativeMethod = ""
		result.MethodRationale = ptOSCForeignKeyRationale
	}

	// Generate executable command for the primary method, and alternative when both are viable.
	// An ALGORITHM/LOCK option inside a versioned comment (/*!NNNNN ... */) cannot be removed
	// from the --alter spec without rewriting the comment, so no command is generated.
	versionedHint := hintInVersionedComment(input.Parsed.RawSQL)
	if versionedHint && (result.Method == ExecGhost || result.Method == ExecPtOSC) {
		result.Warnings = append(result.Warnings,
			"An ALGORITHM/LOCK option is inside a versioned comment (/*!...*/); remove it from the statement to get the gh-ost / pt-online-schema-change command.")
	}
	switch {
	case versionedHint:
	case result.Method == ExecGhost:
		result.ExecutionCommand = generateGhostCommand(input)
		if result.AlternativeMethod == ExecPtOSC {
			result.AlternativeExecutionCommand = generatePtOSCCommand(input, false)
		}
	case result.Method == ExecPtOSC:
		result.ExecutionCommand = generatePtOSCCommand(input, input.Topo.Type == topology.Galera)
	}

	// The statement cannot run as written, and gh-ost / pt-osc fail the same way on their
	// shadow table (verified: the error also happens on an empty table). Replace the
	// tool recommendation with the rewrite.
	if unsafeFn != "" {
		result.Method = ExecRewrite
		result.AlternativeMethod = ""
		result.MethodRationale = ""
		result.ExecutionCommand = ""
		result.AlternativeExecutionCommand = ""
		result.Recommendation = unsafeDefaultRecommendation(unsafeFn)
	}

	// Build an optimized copy-paste DDL for ALTER TABLE with INSTANT/INPLACE algorithm.
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(input.Parsed.RawSQL)), "ALTER TABLE") {
		result.OptimizedDDL = buildOptimizedDDL(input.Parsed.RawSQL, natural)
	}

	// Warn when an explicit ALGORITHM=/LOCK= request conflicts with what the operation supports.
	checkRequestedAlgorithmLock(input.Parsed, natural, result)
	if requestRejected {
		// The "more expensive than necessary" advice would imply that the statement runs.
		kept := result.Warnings[:0]
		for _, w := range result.Warnings {
			if !strings.Contains(w, "forces a more expensive mode") {
				kept = append(kept, w)
			}
		}
		result.Warnings = kept
	}
	if w := instantFKRenameBugWarning(input.Parsed, input.Meta); w != "" {
		// "MySQL will reject this statement" would be wrong: the change is applied.
		kept := result.Warnings[:0]
		for _, old := range result.Warnings {
			if !strings.HasPrefix(old, "Requested ALGORITHM=INSTANT is not supported") {
				kept = append(kept, old)
			}
		}
		result.Warnings = append(kept, w)
	}

	// Generate rollback SQL — not for a statement MySQL rejects: there is nothing to undo.
	if result.Method != ExecRewrite {
		generateDDLRollback(input, result)
	} else {
		result.RollbackNotes = "Nothing to roll back: MySQL rejects this statement, so it makes no change."
	}
}

// Regexes to strip explicit ALGORITHM=/LOCK= clauses from an ALTER TABLE statement.
// Values are anchored to the valid keyword sets so a column named "lock" is never matched.
var (
	// Clause preceded by a comma: "..., ALGORITHM=INPLACE" (mid or end of option list).
	// The separators also accept the mask bytes (maskComment, maskLineComment), so a
	// comment between the comma and the clause does not hide it.
	reTrailingAlgoLock = regexp.MustCompile(`(?i),[\s\x00\x01]*(?:ALGORITHM\s*=?\s*(?:INSTANT|INPLACE|COPY|DEFAULT)|LOCK\s*=?\s*(?:NONE|SHARED|EXCLUSIVE|DEFAULT))\b`)
	// Clause followed by a comma: "ALTER TABLE t ALGORITHM=INPLACE, ADD ..." (first in option list).
	reLeadingAlgoLock = regexp.MustCompile(`(?i)\b(?:ALGORITHM\s*=?\s*(?:INSTANT|INPLACE|COPY|DEFAULT)|LOCK\s*=?\s*(?:NONE|SHARED|EXCLUSIVE|DEFAULT))[\s\x00\x01]*,[\s\x00\x01]*`)
)

// stripAlgorithmLockClauses removes explicit ALGORITHM=/LOCK= clauses from an ALTER TABLE
// statement so canonical hints can be re-appended without duplication. Text inside string
// literals, quoted identifiers and comments is never touched (issue #68: COMMENT
// 'x, lock none' used to lose ", lock none").
func stripAlgorithmLockClauses(sql string) string {
	sql = removeUnquotedMatches(sql, reTrailingAlgoLock)
	sql = removeUnquotedMatches(sql, reLeadingAlgoLock)
	return strings.TrimSpace(sql)
}

// removeUnquotedMatches deletes every match of re that lies outside quotes and comments.
// Matching runs on a masked copy of sql (same length, quoted/comment bytes replaced), and
// the matched byte ranges are then cut from the original, so offsets stay aligned.
func removeUnquotedMatches(sql string, re *regexp.Regexp) string {
	locs := re.FindAllIndex(maskQuotedAndComments(sql), -1)
	if len(locs) == 0 {
		return sql
	}
	var b strings.Builder
	prev := 0
	for _, l := range locs {
		b.WriteString(sql[prev:l[0]])
		prev = l[1]
	}
	b.WriteString(sql[prev:])
	return b.String()
}

// Mask bytes. Neither is a word character nor whitespace, so a masked comment glued to a
// clause ("LOCK=NONE/* x */") does not break the regexes' \b word boundaries.
const (
	maskComment     = 0x00 // quoted text and block comments
	maskLineComment = 0x01 // "-- " and "#" comments, which run to the end of the line
	maskVersioned   = 0x02 // /*!NNNNN ... */ comments; not a separator, so never cut in half
)

// maskQuotedAndComments returns a byte copy of sql in which the contents of '...', "..."
// and `...` (with MySQL's doubled-quote and backslash escapes) and /* ... */ comments are
// replaced by maskComment, and "-- " / "#" line comments by maskLineComment, so the
// ALGORITHM/LOCK regexes never match user text. Versioned comments /*!NNNNN ... */ (which
// MySQL executes) are masked whole with maskVersioned, which the regexes do not treat as a
// separator, so they are never cut in half; buildOptimizedDDL refuses to suggest a DDL
// when one of them carries a hint (see hintInVersionedComment).
// An unterminated quote or comment masks the rest of the statement.
func maskQuotedAndComments(sql string) []byte {
	m := []byte(sql)
	n := len(m)
	maskTo := func(from, to int, b byte) {
		for k := from; k < to && k < n; k++ {
			m[k] = b
		}
	}
	for i := 0; i < n; {
		c := sql[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			j := i + 1
			for j < n {
				if sql[j] == '\\' && c != '`' {
					j += 2 // backslash escape (not for identifiers)
					continue
				}
				if sql[j] == c {
					if j+1 < n && sql[j+1] == c {
						j += 2 // doubled quote stays inside
						continue
					}
					break
				}
				j++
			}
			maskTo(i+1, j, maskComment) // keep the delimiters, mask the contents
			i = j + 1
		case c == '/' && i+2 < n && sql[i+1] == '*' && sql[i+2] == '!':
			end := strings.Index(sql[i+3:], "*/")
			if end < 0 {
				maskTo(i, n, maskVersioned)
				return m
			}
			maskTo(i, i+3+end+2, maskVersioned)
			i += 3 + end + 2
		case c == '/' && i+1 < n && sql[i+1] == '*':
			end := strings.Index(sql[i+2:], "*/")
			if end < 0 {
				maskTo(i, n, maskComment)
				return m
			}
			maskTo(i, i+2+end+2, maskComment)
			i += 2 + end + 2
		case c == '#' || (c == '-' && i+2 < n && sql[i+1] == '-' && (sql[i+2] == ' ' || sql[i+2] == '\t')):
			end := strings.IndexByte(sql[i:], '\n')
			if end < 0 {
				maskTo(i, n, maskLineComment)
				return m
			}
			maskTo(i, i+end, maskLineComment)
			i += end
		default:
			i++
		}
	}
	return m
}

// endsInLineComment reports whether sql (ignoring trailing whitespace) ends inside a
// "-- " or "#" comment, where anything appended on the same line would be swallowed.
func endsInLineComment(sql string) bool {
	m := maskQuotedAndComments(strings.TrimRight(sql, " \t\r\n"))
	return len(m) > 0 && m[len(m)-1] == maskLineComment
}

// trimStatementEnd removes the statement terminator(s): a trailing ';' together with any
// whitespace or comments after it ("ALTER ...; -- done" -> "ALTER ..."). A ';' that is
// part of a string literal or comment is left in place.
func trimStatementEnd(sql string) string {
	for {
		sql = strings.TrimRight(sql, " \t\r\n")
		m := maskQuotedAndComments(sql)
		cut := -1
		for k := len(m) - 1; k >= 0; k-- {
			b := m[k]
			if b == ';' {
				cut = k
				break
			}
			// Only whitespace and comment bytes may follow the terminator; quoted text is
			// always closed by an unmasked delimiter, so it stops the scan.
			if b != ' ' && b != '\t' && b != '\r' && b != '\n' && b != maskComment && b != maskLineComment && b != maskVersioned {
				break
			}
		}
		if cut < 0 {
			return sql
		}
		sql = sql[:cut]
	}
}

// reHintInText finds an ALGORITHM/LOCK option inside the text of a versioned comment.
var reHintInText = regexp.MustCompile(`(?i)\b(?:ALGORITHM|LOCK)\s*=?\s*(?:INSTANT|INPLACE|COPY|DEFAULT|NONE|SHARED|EXCLUSIVE)\b`)

// hintInVersionedComment reports whether a /*!NNNNN ... */ comment (executed by MySQL)
// contains an ALGORITHM/LOCK option. Such an option cannot be removed without rewriting
// the comment, so no suggested DDL is built for the statement.
func hintInVersionedComment(sql string) bool {
	m := maskQuotedAndComments(sql)
	for i := 0; i < len(m); {
		if m[i] != maskVersioned {
			i++
			continue
		}
		j := i
		for j < len(m) && m[j] == maskVersioned {
			j++
		}
		if reHintInText.MatchString(sql[i:j]) {
			return true
		}
		i = j
	}
	return false
}

// buildOptimizedDDL appends an ALGORITHM hint (plus LOCK for INPLACE) to an ALTER TABLE statement so the user
// can copy-paste it directly. Returns empty string for COPY or DEPENDS (no improvement possible).
func buildOptimizedDDL(rawSQL string, c DDLClassification) string {
	if c.Algorithm != AlgoInstant && c.Algorithm != AlgoInplace {
		return ""
	}
	if hintInVersionedComment(rawSQL) {
		return ""
	}
	sql := trimStatementEnd(strings.TrimSpace(rawSQL))
	sql = trimStatementEnd(stripAlgorithmLockClauses(sql))
	// A trailing "-- " / "#" comment would swallow hints appended on the same line.
	if endsInLineComment(sql) {
		sql += "\n"
	}
	// MySQL only accepts LOCK=DEFAULT with ALGORITHM=INSTANT; an explicit LOCK=NONE fails
	// with ERROR 1221 (issue #64). INSTANT never locks, so the clause adds nothing.
	if c.Algorithm == AlgoInstant {
		return fmt.Sprintf("%s, ALGORITHM=INSTANT;", sql)
	}
	return fmt.Sprintf("%s, ALGORITHM=%s, LOCK=%s;", sql, c.Algorithm, c.Lock)
}

// algorithmCost orders algorithms from cheapest to most expensive. Unknown values return -1.
func algorithmCost(a string) int {
	switch strings.ToUpper(a) {
	case "INSTANT":
		return 0
	case "INPLACE":
		return 1
	case "COPY":
		return 2
	}
	return -1
}

// lockCost orders lock levels from least to most restrictive. Unknown values return -1.
func lockCost(l string) int {
	switch strings.ToUpper(l) {
	case "NONE":
		return 0
	case "SHARED":
		return 1
	case "EXCLUSIVE":
		return 2
	}
	return -1
}

// applyRequestedAlgorithmLock returns what MySQL runs when the statement asks for a valid but
// more expensive ALGORITHM, or a stricter LOCK, than the operation needs (issue #72). A
// request MySQL rejects (cheaper than supported) leaves c unchanged; the warning covers it.
// Verified on 8.0.28, 8.0.46 and 8.4.13:
//   - ALGORITHM=INPLACE on an INSTANT operation runs INPLACE; ADD/DROP of a regular column
//     then rebuilds the table, other operations (SET DEFAULT, ...) do not;
//   - ALGORITHM=COPY always copies the table (LOCK=SHARED unless EXCLUSIVE is asked);
//   - LOCK= without ALGORITHM= leaves an INSTANT operation INSTANT, and is honored by an
//     INPLACE or COPY one (ADD INDEX, LOCK=SHARED blocks writes).
func applyRequestedAlgorithmLock(c DDLClassification, p *parser.ParsedSQL, meta *mysql.TableMetadata) DDLClassification {
	nat := algorithmCost(string(c.Algorithm))
	if nat < 0 {
		return c // DEPENDS or unclassified
	}
	req := algorithmCost(p.RequestedAlgorithm)
	if req >= 0 && req < nat {
		return c // rejected by MySQL
	}
	out := c
	if req > nat {
		reqName := strings.ToUpper(p.RequestedAlgorithm)
		switch Algorithm(reqName) {
		case AlgoInplace:
			out = DDLClassification{Algorithm: AlgoInplace, Lock: LockNone,
				RebuildsTable: c.RebuildsTable || requestedInplaceRebuilds(p, meta)}
		case AlgoCopy:
			out = DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true}
		}
		out.Notes = fmt.Sprintf("Runs as requested with ALGORITHM=%s; the operation itself supports ALGORITHM=%s.", reqName, c.Algorithm)
	}
	if out.Algorithm != AlgoInstant {
		if l := lockCost(p.RequestedLock); l > lockCost(string(out.Lock)) {
			out.Lock = LockLevel(strings.ToUpper(p.RequestedLock))
		}
	}
	return out
}

// alignRequestedSubOps makes the per-sub-operation breakdown match a classification that a
// requested ALGORITHM= raised (issue #72): every cheaper sub-operation runs with the requested
// algorithm. Under INPLACE an ADD/DROP of a regular column rebuilds, other sub-operations do
// not; under COPY every sub-operation is a copy.
func alignRequestedSubOps(runs DDLClassification, subOps []parser.SubOperation, results []SubOpResult, meta *mysql.TableMetadata) {
	for i := range results {
		c := &results[i].Classification
		if algorithmCost(string(c.Algorithm)) >= algorithmCost(string(runs.Algorithm)) {
			// Same (or stronger) algorithm: only a stricter requested lock applies.
			if c.Algorithm != AlgoInstant && lockCost(string(runs.Lock)) > lockCost(string(c.Lock)) {
				c.Lock = runs.Lock
			}
			continue
		}
		c.Algorithm = runs.Algorithm
		switch runs.Algorithm {
		case AlgoCopy:
			c.Lock = runs.Lock
			c.RebuildsTable = true
		case AlgoInplace:
			if lockCost(string(runs.Lock)) > lockCost(string(c.Lock)) {
				c.Lock = runs.Lock
			}
			if i < len(subOps) && instantFallbackRebuilds(subOps[i], meta) {
				c.RebuildsTable = true
			}
		}
		c.Notes = fmt.Sprintf("Runs as requested with ALGORITHM=%s.", runs.Algorithm)
	}
}

// lockEffect describes, in words, what a lock level blocks.
func lockEffect(l LockLevel) string {
	switch l {
	case LockExclusive:
		return "reads and writes blocked"
	case LockShared:
		return "reads allowed but writes blocked"
	}
	return "concurrent reads and writes allowed"
}

// blockedByLock names what an online tool avoids blocking for a lock level.
func blockedByLock(l LockLevel) string {
	if l == LockExclusive {
		return "blocking reads and writes"
	}
	return "blocking writes"
}

// requestedInplaceRebuilds reports whether forcing ALGORITHM=INPLACE on an INSTANT statement
// rebuilds the table: it does when any operation is an ADD/DROP of a regular column (the
// same fallback as a compound ALTER that cannot run INSTANT, issue #63).
func requestedInplaceRebuilds(p *parser.ParsedSQL, meta *mysql.TableMetadata) bool {
	ops := p.SubOperations
	if len(ops) == 0 {
		ops = []parser.SubOperation{{Op: p.DDLOp, ColumnName: p.ColumnName}}
	}
	for _, op := range ops {
		if instantFallbackRebuilds(op, meta) {
			return true
		}
	}
	return false
}

// checkRequestedAlgorithmLock compares an explicit ALGORITHM=/LOCK= request in the statement
// against the operation's own classification c (and, for the lock, against what runs:
// result.Classification) and warns when MySQL would reject the statement
// (requested mode less restrictive than the operation supports) or when the request forces
// a more expensive mode than necessary.
func checkRequestedAlgorithmLock(parsed *parser.ParsedSQL, c DDLClassification, result *Result) {
	// MySQL rejects the statement for another reason, already explained; an
	// ER_ALTER_OPERATION_NOT_SUPPORTED warning would name the wrong error.
	if result.Method == ExecRewrite {
		return
	}

	if req := algorithmCost(parsed.RequestedAlgorithm); req >= 0 {
		supported := algorithmCost(string(c.Algorithm))
		switch {
		case supported < 0:
			// DEPENDS or unclassified: cannot validate the request.
		case req < supported:
			result.Warnings = append(result.Warnings, fmt.Sprintf(
				"Requested ALGORITHM=%s is not supported for this operation (requires %s). MySQL will reject this statement with ER_ALTER_OPERATION_NOT_SUPPORTED.",
				strings.ToUpper(parsed.RequestedAlgorithm), c.Algorithm,
			))
		case req > supported:
			result.Warnings = append(result.Warnings, fmt.Sprintf(
				"Requested ALGORITHM=%s forces a more expensive mode than necessary: this operation supports ALGORITHM=%s.",
				strings.ToUpper(parsed.RequestedAlgorithm), c.Algorithm,
			))
		}
	}

	// ALGORITHM=INSTANT with an explicit LOCK=NONE/SHARED/EXCLUSIVE is a usage error in
	// MySQL (ERROR 1221) whatever the operation; only LOCK=DEFAULT is accepted (issue #64).
	if strings.EqualFold(parsed.RequestedAlgorithm, "instant") && lockCost(parsed.RequestedLock) >= 0 {
		result.Warnings = append(result.Warnings, fmt.Sprintf(
			"ALGORITHM=INSTANT cannot be combined with LOCK=%s: MySQL will reject this statement with ERROR 1221. Remove the LOCK clause (INSTANT never locks the table).",
			strings.ToUpper(parsed.RequestedLock),
		))
	}

	// The lock is checked against what runs: ALGORITHM=COPY, LOCK=NONE is rejected even
	// when the operation itself would support LOCK=NONE.
	if req := lockCost(parsed.RequestedLock); req >= 0 {
		supported := lockCost(string(result.Classification.Lock))
		if supported >= 0 && req < supported {
			result.Warnings = append(result.Warnings, fmt.Sprintf(
				"Requested LOCK=%s is not supported for this operation as written (ALGORITHM=%s requires LOCK=%s). MySQL will reject this statement.",
				strings.ToUpper(parsed.RequestedLock), result.Classification.Algorithm, result.Classification.Lock,
			))
		}
		// A stricter lock than the operation needs is honored by MySQL: say it can be dropped.
		if natural := lockCost(string(c.Lock)); c.Algorithm != AlgoInstant && result.Classification.Algorithm == c.Algorithm && natural >= 0 && req > natural && supported >= 0 && req <= supported {
			result.Warnings = append(result.Warnings, fmt.Sprintf(
				"Requested LOCK=%s blocks more than necessary: this operation supports LOCK=%s.",
				strings.ToUpper(parsed.RequestedLock), c.Lock,
			))
		}
	}
}

func analyzeDML(input Input, result *Result) {
	result.DMLOp = input.Parsed.DMLOp
	result.HasWhere = input.Parsed.HasWhere
	result.AffectedRows = estimateAffectedRows(input)

	if input.Meta.RowCount > 0 {
		result.AffectedPct = float64(result.AffectedRows) / float64(input.Meta.RowCount) * 100
	}

	// Estimate write-set size
	result.WriteSetSize = result.AffectedRows * input.Meta.AvgRowLength

	// Check for missing WHERE clause
	if !result.HasWhere && (result.DMLOp == parser.Delete || result.DMLOp == parser.Update) {
		result.Risk = RiskDangerous
		result.Warnings = append(result.Warnings, "No WHERE clause! This will affect ALL rows in the table.")
	}

	// Determine chunking need
	const chunkThreshold int64 = 100000 // 100K rows
	switch {
	case result.AffectedRows > chunkThreshold:
		result.Risk = RiskDangerous
		result.Method = ExecChunked
		result.ChunkCount = (result.AffectedRows + int64(input.ChunkSize) - 1) / int64(input.ChunkSize)
		result.Recommendation = fmt.Sprintf(
			"Affecting ~%s rows (%.1f%%). Chunk into batches of %d rows with sleep between chunks to avoid lock contention and replication lag.",
			formatNumber(result.AffectedRows), result.AffectedPct, input.ChunkSize,
		)
	case result.AffectedRows > 10000:
		result.Risk = RiskCaution
		result.Method = ExecDirect
		result.Recommendation = fmt.Sprintf(
			"Affecting ~%s rows (%.1f%%). Moderate impact. Direct execution OK during low-traffic window, but consider chunking if you want to be safe.",
			formatNumber(result.AffectedRows), result.AffectedPct,
		)
	default:
		if result.Risk == "" {
			result.Risk = RiskSafe
		}
		result.Method = ExecDirect
		result.Recommendation = fmt.Sprintf(
			"Affecting ~%s rows (%.1f%%). Small operation. Safe to run directly.",
			formatNumber(result.AffectedRows), result.AffectedPct,
		)
	}

	// Check triggers
	for _, trigger := range input.Meta.Triggers {
		event := strings.ToUpper(trigger.Event)
		dmlOp := strings.ToUpper(string(result.DMLOp))
		if event == dmlOp {
			result.Warnings = append(result.Warnings, fmt.Sprintf(
				"Trigger %s (%s %s) will fire for each affected row. Verify target table can handle the write volume.",
				trigger.Name, trigger.Timing, trigger.Event,
			))
		}
	}

	// Generate rollback plan
	generateDMLRollback(input, result)

	// Generate chunked script if needed
	if result.Method == ExecChunked {
		generateChunkedScript(input, result)
	}
}

func estimateAffectedRows(input Input) int64 {
	// If EXPLAIN-based estimate was provided, use it
	if input.EstimatedRows > 0 {
		return input.EstimatedRows
	}

	// Fallback: if no WHERE clause, entire table is affected
	if !input.Parsed.HasWhere {
		return input.Meta.RowCount
	}

	// If no estimate provided and has WHERE, return 0
	// (caller should provide EXPLAIN estimate for accurate results)
	return 0
}

// applyConvertCharsetClassification refines the DDL matrix baseline for CONVERT TO CHARACTER SET.
// Per WL#11605: if any indexed string column exists the algorithm must be COPY; otherwise INPLACE
// is permitted. In both cases MySQL always acquires a SHARED lock — concurrent DML is never allowed.
func applyConvertCharsetClassification(input Input, result *Result) {
	// Build set of indexed column names (case-insensitive).
	indexedCols := make(map[string]bool)
	for _, idx := range input.Meta.Indexes {
		for _, col := range idx.Columns {
			indexedCols[strings.ToLower(col)] = true
		}
	}

	// Find which indexed columns are string types.
	var indexedStringCols []string
	for _, col := range input.Meta.Columns {
		if indexedCols[strings.ToLower(col.Name)] && isStringType(col.Type) {
			indexedStringCols = append(indexedStringCols, col.Name)
		}
	}

	if len(indexedStringCols) > 0 {
		result.Classification = DDLClassification{
			Algorithm:     AlgoCopy,
			Lock:          LockShared,
			RebuildsTable: true,
			Notes: fmt.Sprintf(
				"COPY algorithm required: indexed string column(s) (%s) cannot have their collation changed INPLACE (WL#11605). Reads allowed, writes blocked during full table rebuild.",
				strings.Join(indexedStringCols, ", "),
			),
		}
	} else {
		result.Classification = DDLClassification{
			Algorithm:     AlgoInplace,
			Lock:          LockShared,
			RebuildsTable: true,
			Notes:         "INPLACE possible (no indexed string columns), but CONVERT TO CHARACTER SET always acquires SHARED lock — writes are blocked for the entire rebuild regardless of algorithm.",
		}
		result.Warnings = append(result.Warnings,
			"No indexed string columns: INPLACE algorithm is used, but CONVERT TO CHARACTER SET always holds a SHARED lock. Writes are blocked during the entire table rebuild.",
		)
	}
}

// isStringType reports whether a MySQL column type is a character string type
// (varchar, char, text family, enum, set) that participates in character set encoding.
func isStringType(colType string) bool {
	lower := strings.ToLower(colType)
	for _, prefix := range []string{"varchar", "char", "tinytext", "mediumtext", "longtext", "text", "enum", "set"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// classifySubOp returns the DDL classification and any warnings for a single sub-operation
// within a multi-op ALTER TABLE, applying the same live-metadata refinements as analyzeDDL.
func classifySubOp(subOp parser.SubOperation, meta *mysql.TableMetadata, fkChecksDisabled bool, v mysql.ServerVersion) (DDLClassification, []string) {
	var warnings []string

	// Matrix baseline — with the AUTO_INCREMENT override handled up front.
	var cls DDLClassification
	if subOp.Op == parser.AddColumn && subOp.HasAutoIncrement {
		cls = DDLClassification{Algorithm: AlgoInplace, Lock: LockShared, RebuildsTable: true,
			Notes: "ADD COLUMN with AUTO_INCREMENT: INPLACE with SHARED lock minimum. Full table rebuild required."}
	} else {
		patch := v.EffectivePatch()
		cls = adjustForColumnPosition(ClassifyDDL(subOp.Op, v.Major, v.Minor, patch), subOp.Op, subOp.IsFirstAfter, v.Major, v.Minor, patch)
	}

	switch subOp.Op {
	case parser.AddColumn:
		// STORED generated column requires COPY.
		if subOp.IsGeneratedStored {
			cls = DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true,
				Notes: "ADD STORED generated column requires COPY algorithm."}
			warnings = append(warnings, "STORED generated column in compound ALTER: COPY with LOCK=SHARED required.")
		}
		// Expression default (DEFAULT (...)) requires COPY (issue #59).
		if subOp.HasDefaultExpr {
			cls = defaultExprClassification()
			warnings = append(warnings, defaultExprWarning)
		}

	case parser.DropColumn:
		if meta != nil {
			// STORED generated column drop: INPLACE + rebuild.
			for _, col := range meta.Columns {
				if strings.EqualFold(col.Name, subOp.ColumnName) && col.IsStoredGenerated {
					cls = DDLClassification{Algorithm: AlgoInplace, Lock: LockNone, RebuildsTable: true,
						Notes: "DROP STORED generated column: INPLACE with table rebuild."}
					break
				}
				// VIRTUAL generated column: no stored values, no rebuild where not INSTANT.
				if strings.EqualFold(col.Name, subOp.ColumnName) && col.IsVirtualGenerated && cls.Algorithm != AlgoInstant {
					cls = DDLClassification{Algorithm: AlgoInplace, Lock: LockNone, RebuildsTable: false,
						Notes: "DROP VIRTUAL generated column: INPLACE, metadata-only."}
					break
				}
			}
			// Indexed column: downgrade INSTANT to INPLACE + rebuild.
			if cls.Algorithm == AlgoInstant {
				for _, idx := range meta.Indexes {
					for _, idxCol := range idx.Columns {
						if strings.EqualFold(idxCol, subOp.ColumnName) {
							cls = DDLClassification{Algorithm: AlgoInplace, Lock: LockNone, RebuildsTable: true,
								Notes: fmt.Sprintf("DROP COLUMN on indexed column '%s': INPLACE with rebuild.", subOp.ColumnName)}
							warnings = append(warnings, fmt.Sprintf(
								"Column '%s' is part of index '%s'. Consider dropping the index first.",
								subOp.ColumnName, idx.Name))
							break
						}
					}
					if cls.Algorithm == AlgoInplace {
						break
					}
				}
			}
		}

	case parser.ChangeColumn:
		if subOp.OldColumnName != "" && subOp.NewColumnType != "" && meta != nil {
			oldType := findColumnType(meta.Columns, subOp.OldColumnName)
			if oldType != "" && normalizeColumnType(oldType) != normalizeColumnType(subOp.NewColumnType) {
				cls = DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true,
					Notes: "Data type change requires COPY algorithm."}
				warnings = append(warnings, fmt.Sprintf(
					"Column '%s' type change detected: %s → %s. COPY algorithm required.",
					subOp.OldColumnName, oldType, subOp.NewColumnType,
				))
			}
		}
		if !strings.EqualFold(subOp.OldColumnName, subOp.ColumnName) {
			cls = inboundFKBlocksInstantRename(cls, subOp.OldColumnName, meta)
		}
		if cls.Algorithm != AlgoCopy && nullabilityChangeRebuilds(meta, subOp.OldColumnName, subOp.NewColumnType, subOp.NewColumnNullable) {
			cls = nullabilityChangeClassification()
		}

	case parser.AddFulltextIndex:
		cls = subsequentFulltextIndex(cls, meta)

	case parser.ModifyColumn:
		if subOp.NewColumnType != "" && meta != nil {
			oldType := findColumnType(meta.Columns, subOp.ColumnName)
			if oldType != "" {
				if subOp.NewColumnCharset == "" {
					// No charset change: try INSTANT/INPLACE optimizations.
					if c, ok := classifyModifyColumnEnum(oldType, subOp.NewColumnType); ok {
						cls = c
					} else {
						charset := findColumnCharset(meta.Columns, subOp.ColumnName)
						if c, ok := classifyModifyColumnVarchar(oldType, subOp.NewColumnType, charset); ok {
							cls = c
						}
					}
				}
			}
		}

	case parser.AddPrimaryKey:
		if len(subOp.IndexColumns) > 0 && meta != nil {
			for _, colName := range subOp.IndexColumns {
				for _, col := range meta.Columns {
					if strings.EqualFold(col.Name, colName) && col.Nullable {
						cls = DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true,
							Notes: "Nullable PK column requires COPY."}
						warnings = append(warnings, fmt.Sprintf(
							"Column '%s' is nullable: ADD PRIMARY KEY on a nullable column requires COPY algorithm.",
							colName,
						))
						break
					}
				}
				if cls.Algorithm == AlgoCopy {
					break
				}
			}
		}

	case parser.AddForeignKey:
		if !fkChecksDisabled {
			cls = DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true,
				Notes: "ADD FOREIGN KEY with foreign_key_checks=ON requires COPY."}
			warnings = append(warnings, "foreign_key_checks=ON: COPY algorithm required for ADD FOREIGN KEY.")
		}

	case parser.ChangeEngine:
		if subOp.NewEngine != "" && meta != nil && strings.EqualFold(subOp.NewEngine, meta.Engine) {
			cls = DDLClassification{Algorithm: AlgoInplace, Lock: LockNone, RebuildsTable: true,
				Notes: "ENGINE=<same engine>: equivalent to ALTER TABLE ... FORCE. INPLACE rebuild."}
		}
	}

	if (subOp.Op == parser.ModifyColumn || subOp.Op == parser.ChangeColumn) && subOp.IsFirstAfter {
		cls = applyColumnReorder(cls, subOp, meta)
	}
	if subOp.Op == parser.RenameColumn {
		cls = refineRenameColumn(cls, subOp.OldColumnName, meta, v)
	}

	return cls, warnings
}

// refineRenameColumn adjusts the matrix verdict for RENAME COLUMN (issue #71): INSTANT from
// 8.0.28 (the matrix range V8_0_Instant starts at 8.0.12), except for a column that another
// table's FOREIGN KEY references, which MySQL renames INPLACE without a rebuild (ERROR 1846
// for INSTANT). Verified on 8.0.28, 8.0.46 and 8.4.13.
func refineRenameColumn(c DDLClassification, oldName string, meta *mysql.TableMetadata, v mysql.ServerVersion) DDLClassification {
	if v.Major == 8 && v.Minor == 0 && v.EffectivePatch() == 28 {
		c = DDLClassification{Algorithm: AlgoInstant, Lock: LockNone, Notes: "INSTANT, metadata-only."}
	}
	return inboundFKBlocksInstantRename(c, oldName, meta)
}

// instantFKRenameBugWarning flags a MySQL bug (8.0.28, 8.0.46 and 8.4.13): with
// ALGORITHM=INSTANT, renaming (RENAME COLUMN or CHANGE COLUMN) a column that another table's
// FOREIGN KEY references together with an ADD COLUMN fails with a bogus ERROR 1146 "Table
// ... doesn't exist" but leaves the rename and the new column applied. A plain rejection
// (ERROR 1846) would change nothing, so the usual "MySQL will reject" warning is misleading.
func instantFKRenameBugWarning(p *parser.ParsedSQL, meta *mysql.TableMetadata) string {
	if !strings.EqualFold(p.RequestedAlgorithm, "instant") || meta == nil || len(p.SubOperations) < 2 {
		return ""
	}
	hasAdd, renamed := false, ""
	for _, s := range p.SubOperations {
		switch {
		case s.Op == parser.AddColumn:
			hasAdd = true
		case s.Op == parser.RenameColumn || (s.Op == parser.ChangeColumn && !strings.EqualFold(s.OldColumnName, s.ColumnName)):
			if inboundFKBlocksInstantRename(DDLClassification{Algorithm: AlgoInstant}, s.OldColumnName, meta).Algorithm != AlgoInstant {
				renamed = s.OldColumnName
			}
		}
	}
	if !hasAdd || renamed == "" {
		return ""
	}
	return fmt.Sprintf("MySQL bug: with ALGORITHM=INSTANT this statement fails with a misleading ERROR 1146 (\"table doesn't exist\") but still renames '%s' and adds the column. Remove ALGORITHM=INSTANT; if it already ran, check SHOW CREATE TABLE before retrying.", renamed)
}

// hasSubOp reports whether the statement (single or compound) contains an operation op.
func hasSubOp(p *parser.ParsedSQL, op parser.DDLOperation) bool {
	if p.DDLOp == op {
		return true
	}
	for _, s := range p.SubOperations {
		if s.Op == op {
			return true
		}
	}
	return false
}

// quoteIdent backtick-quotes a MySQL identifier, doubling embedded backticks, so a name
// taken from the user's statement cannot break out of the generated SQL.
func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// inboundFKBlocksInstantRename lowers an INSTANT rename (RENAME COLUMN, or CHANGE COLUMN with
// a new name) of a column that another table's FOREIGN KEY references to INPLACE without a
// rebuild: MySQL rejects INSTANT with ERROR 1846 "Columns participating in a foreign key are
// renamed". Verified on 8.0.28, 8.0.46 and 8.4.13. Inbound keys from tables the user cannot
// see are not in the metadata, so they cannot be detected.
func inboundFKBlocksInstantRename(c DDLClassification, oldName string, meta *mysql.TableMetadata) DDLClassification {
	if c.Algorithm != AlgoInstant || meta == nil {
		return c
	}
	for _, fk := range meta.InboundForeignKeys {
		for _, col := range fk.ReferencedCols {
			if strings.EqualFold(col, oldName) {
				return DDLClassification{Algorithm: AlgoInplace, Lock: LockNone,
					Notes: fmt.Sprintf("Column is referenced by FOREIGN KEY %s on %s: INSTANT is not supported; INPLACE, metadata-only.", fk.Name, fk.ChildTable)}
			}
		}
	}
	return c
}

// applyColumnReorder returns the classification for a MODIFY/CHANGE that moves a column
// with FIRST/AFTER, starting from the classification of the column change itself.
// Verified on MySQL 8.0.28, 8.0.29, 8.0.46 and 8.4.13 (InnoDB TABLE_ID changes):
//   - regular column: never INSTANT (ERROR 1845). INPLACE with a table rebuild when the
//     column provably keeps its type, character set, collation and AUTO_INCREMENT (or the
//     type change is itself INPLACE: VARCHAR extension, ENUM append, NULL/NOT NULL); COPY
//     otherwise. A text column whose definition omits COLLATE takes the table default
//     collation, so it is only "unchanged" when it already uses that collation;
//   - generated column (VIRTUAL or STORED): reported as COPY. That is exact on 8.0; 8.4 can
//     run an unchanged definition INSTANT (VIRTUAL) or INPLACE (STORED), which dbsafe cannot
//     prove without comparing expressions (#75).
//
// Anything that cannot be proven from the metadata keeps COPY.
func applyColumnReorder(c DDLClassification, subOp parser.SubOperation, meta *mysql.TableMetadata) DDLClassification {
	copyCls := func(note string) DDLClassification {
		return DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true, Notes: note}
	}
	if subOp.IsGeneratedColumn {
		return copyCls("Generated column reorder (FIRST/AFTER): COPY. Writes blocked during the copy.")
	}
	col := reorderColumn(subOp, meta)
	if !reorderKeepsColumnAttributes(subOp, col, meta) {
		return copyCls("Column reorder that may change the character set, collation, AUTO_INCREMENT or generated status: COPY. Writes blocked during the copy.")
	}
	if c.Algorithm == AlgoCopy {
		if subOp.NewColumnType == "" || normalizeColumnType(col.Type) != normalizeColumnType(subOp.NewColumnType) {
			c.RebuildsTable = true
			return c
		}
		c.Lock = LockNone
	} else if c.Lock != LockShared && c.Lock != LockExclusive {
		c.Lock = LockNone
	}
	c.Algorithm = AlgoInplace
	c.RebuildsTable = true
	c.Notes = "Column reorder (FIRST/AFTER): INPLACE with a table rebuild (never INSTANT). Concurrent DML allowed."
	return c
}

// reorderColumn returns the metadata of the column being moved (the old name for CHANGE).
func reorderColumn(subOp parser.SubOperation, meta *mysql.TableMetadata) *mysql.ColumnInfo {
	if subOp.Op == parser.ChangeColumn {
		return findColumnInfo(meta, subOp.OldColumnName)
	}
	return findColumnInfo(meta, subOp.ColumnName)
}

// reorderKeepsColumnAttributes reports whether the new definition provably keeps the
// column's character set, collation, AUTO_INCREMENT and (regular) generated status. It does
// not look at the type itself. A nil column (not in the metadata) is never provable.
func reorderKeepsColumnAttributes(subOp parser.SubOperation, col *mysql.ColumnInfo, meta *mysql.TableMetadata) bool {
	if col == nil || col.IsStoredGenerated || col.IsVirtualGenerated || subOp.HasAutoIncrement != col.IsAutoIncrement || subOp.NewColumnBinary {
		return false
	}
	if col.CharacterSet == nil {
		// Not a text column (information_schema has no charset): only an explicit
		// CHARACTER SET / COLLATE on it could change anything.
		return subOp.NewColumnCharset == "" && subOp.NewColumnCollation == ""
	}
	if subOp.NewColumnCharset != "" && !strings.EqualFold(*col.CharacterSet, subOp.NewColumnCharset) {
		return false
	}
	switch {
	case subOp.NewColumnCollation != "":
		return col.Collation != nil && strings.EqualFold(*col.Collation, subOp.NewColumnCollation)
	case subOp.NewColumnCharset != "":
		// CHARACTER SET without COLLATE picks the charset's default collation: not provable.
		return false
	default:
		// Neither given: the column takes the table's default charset and collation.
		tc := tableDefaultCollation(meta.CreateTable)
		return tc != "" && col.Collation != nil && strings.EqualFold(*col.Collation, tc)
	}
}

// tableDefaultCollationRe matches the table-level "COLLATE=<name>" of SHOW CREATE TABLE.
// Column-level collations are written "COLLATE <name>" (no '='), so they do not match.
var tableDefaultCollationRe = regexp.MustCompile(`(?i)\bCOLLATE=([A-Za-z0-9_]+)`)

// tableDefaultCollation returns the table's default collation from its CREATE TABLE text,
// or "" when it is not written there. Only the table options are searched: the text after
// the closing "\n)" of the column list and before any COMMENT= or partition clause, which
// SHOW CREATE TABLE prints after COLLATE=. So no COMMENT text containing "COLLATE=" matches.
func tableDefaultCollation(createTable string) string {
	i := strings.LastIndex(createTable, "\n)")
	if i < 0 {
		return ""
	}
	opts := createTable[i:]
	for _, stop := range []string{"COMMENT=", "\n/*!", "PARTITION BY"} {
		if j := strings.Index(strings.ToUpper(opts), stop); j >= 0 {
			opts = opts[:j]
		}
	}
	if m := tableDefaultCollationRe.FindStringSubmatch(opts); m != nil {
		return strings.ToLower(m[1])
	}
	return ""
}

// normalizeColumnType lowercases a column type and removes spaces outside quoted ENUM/SET
// values, so "decimal(10, 2)" equals "decimal(10,2)" but 'in progress' stays different from
// 'inprogress'.
func normalizeColumnType(t string) string {
	var b strings.Builder
	inQuote := false
	for _, r := range strings.ToLower(t) {
		if r == '\'' {
			inQuote = !inQuote
		}
		if r == ' ' && !inQuote {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// applyVirtualColumnRules returns COPY (and a warning) when VIRTUAL generated columns make an
// INPLACE statement impossible (issue #73). Verified on MySQL 8.0.28, 8.0.46 and 8.4.13:
//   - rule B (every version): ADD/DROP of a VIRTUAL column combined with anything other than
//     another virtual ADD/DROP, a non-unique ADD INDEX or a DROP INDEX: ERROR 1846 for
//     INPLACE ("INPLACE ADD or DROP of virtual columns cannot be combined with other ALTER
//     TABLE actions"), runs COPY;
//   - rule A (8.0 only): the table already has a VIRTUAL column and the statement drops a
//     regular column or adds one with FIRST/AFTER: ERROR 1846 for INPLACE, runs COPY.
//
// An INSTANT statement is not affected (every operation INSTANT is accepted), nor one that
// is already COPY. Returns c and "" when no rule applies.
func applyVirtualColumnRules(c DDLClassification, subOps []parser.SubOperation, meta *mysql.TableMetadata, v mysql.ServerVersion) (DDLClassification, string) {
	if c.Algorithm != AlgoInplace || len(subOps) == 0 {
		return c, ""
	}
	isVirtualOp := func(s parser.SubOperation) bool {
		switch s.Op {
		case parser.AddColumn:
			return s.HasVirtualColumn
		case parser.DropColumn:
			col := findColumnInfo(meta, s.ColumnName)
			return col != nil && col.IsVirtualGenerated
		}
		return false
	}
	copyCls := DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true}

	// Only a plain (non-unique, column-based) ADD INDEX and a DROP of a known non-unique
	// BTREE index were measured as combinable INPLACE with a virtual ADD/DROP; anything else
	// (unique, FULLTEXT/SPATIAL, functional index, CHECK, unknown index, partitioned table,
	// a positional virtual ADD next to another action) is treated as COPY.
	partitioned := meta != nil && strings.Contains(strings.ToUpper(meta.CreateTable), "PARTITION BY")
	hasVirtualOp, hasVirtualDrop, other := false, false, ""
	newVirtual := map[string]bool{}
	for _, s := range subOps {
		if s.Op == parser.AddColumn {
			for _, name := range s.VirtualColumnNames {
				newVirtual[strings.ToLower(name)] = true
			}
		}
	}
	indexOnNewVirtual := false
	setOther := func(what string) {
		if other == "" {
			other = what
		}
	}
	for _, s := range subOps {
		switch {
		case isVirtualOp(s):
			hasVirtualOp = true
			if s.Op == parser.DropColumn {
				hasVirtualDrop = true
			}
			if s.Op == parser.AddColumn && !s.OnlyGeneratedColumns {
				setOther("an ADD COLUMN of a regular column")
			}
			if s.Op == parser.AddColumn && s.IsFirstAfter && len(subOps) > 1 {
				setOther("another change (the VIRTUAL column is added with FIRST/AFTER)")
			}
		case !partitioned && s.Op == parser.AddIndex && !s.IsUniqueIndex && len(s.IndexColumns) > 0:
			for _, col := range s.IndexColumns {
				if newVirtual[strings.ToLower(col)] {
					indexOnNewVirtual = true
				}
			}
		case !partitioned && s.Op == parser.DropIndex && plainIndex(meta, s.IndexName):
		default:
			setOther(strings.ReplaceAll(string(s.Op), "_", " "))
		}
	}
	if hasVirtualOp && partitioned && len(subOps) > 1 {
		setOther("another change on a partitioned table")
	}
	if indexOnNewVirtual && hasVirtualDrop {
		setOther("an index on a new VIRTUAL column and a VIRTUAL column drop")
	}
	if hasVirtualOp && other != "" {
		copyCls.Notes = "ADD/DROP of a VIRTUAL column combined with another change: COPY (INPLACE is rejected)."
		return copyCls, fmt.Sprintf("Adding or dropping a VIRTUAL generated column together with %s cannot run INPLACE (MySQL ERROR 1846); the table is copied with writes blocked. Running the two changes as separate ALTERs avoids the copy (on MySQL 8.0, do the regular-column change first).", other)
	}

	if v.Major == 8 && v.Minor == 0 && tableHasVirtualColumn(meta) {
		for _, s := range subOps {
			regularDrop := s.Op == parser.DropColumn && !isVirtualOp(s)
			positionalAdd := s.Op == parser.AddColumn && s.IsFirstAfter
			if regularDrop || positionalAdd {
				copyCls.Notes = "MySQL 8.0 table with a VIRTUAL column: this change cannot run INPLACE; COPY."
				return copyCls, "MySQL 8.0: on a table with a VIRTUAL generated column, dropping a column or adding one with FIRST/AFTER cannot run INPLACE (ERROR 1846); the table is copied with writes blocked. MySQL 8.4 runs it INPLACE."
			}
		}
	}
	// An index on a VIRTUAL column added by the same statement is built INPLACE but not online
	// (LOCK=NONE rejected with ERROR 1846, measured on 8.0.28, 8.0.46, 8.4.13).
	if indexOnNewVirtual && c.Algorithm == AlgoInplace && lockCost(string(c.Lock)) < lockCost(string(LockShared)) {
		c.Lock = LockShared
		c.Notes = "Index on a VIRTUAL column added in the same statement: INPLACE with LOCK=SHARED."
		return c, "An index on a VIRTUAL column added in the same statement cannot be built online: writes are blocked during the ALTER (LOCK=NONE is rejected with ERROR 1846). Add the column first, then the index, to keep writes online."
	}

	return c, ""
}

// alignForcedSubOps makes the per-sub-operation breakdown follow a classification that a
// table-wide rule forced: under COPY every sub-operation is a copy; otherwise sub-operations
// take the stricter lock.
func alignForcedSubOps(cls DDLClassification, results []SubOpResult, cause string) {
	for i := range results {
		c := &results[i].Classification
		switch {
		case cls.Algorithm == AlgoCopy && c.Algorithm != AlgoCopy:
			c.Algorithm, c.Lock, c.RebuildsTable = AlgoCopy, cls.Lock, true
			c.Notes = "Part of a statement that " + cause + " forces to COPY: the whole table is copied."
		case cls.Algorithm != AlgoCopy && c.Algorithm != AlgoInstant && lockCost(string(cls.Lock)) > lockCost(string(c.Lock)):
			c.Lock = cls.Lock
		}
	}
}

// applyIndexTypeRules returns the classification for a table that has a FULLTEXT or SPATIAL
// index (issue #79). Verified on MySQL 8.0.28, 8.0.46 and 8.4.13:
//   - FULLTEXT: ADD/DROP of a regular column (even where it would be INSTANT) and any table
//     rebuild are COPY (INSTANT and INPLACE are rejected with ERROR 1846);
//   - SPATIAL: a table rebuild runs INPLACE but LOCK=NONE is rejected (writes blocked);
//     INSTANT operations stay INSTANT.
//
// Operations that do not rebuild are not affected. Returns c and "" when no rule applies.
func applyIndexTypeRules(c DDLClassification, subOps []parser.SubOperation, meta *mysql.TableMetadata) (DDLClassification, string) {
	if c.Algorithm == AlgoCopy || meta == nil {
		return c, ""
	}
	regularAddDrop := false
	for _, s := range subOps {
		switch s.Op {
		case parser.AddColumn:
			if !s.OnlyGeneratedColumns {
				regularAddDrop = true
			}
		case parser.DropColumn:
			if col := findColumnInfo(meta, s.ColumnName); col == nil || !col.IsVirtualGenerated {
				regularAddDrop = true
			}
		}
	}
	if tableHasIndexType(meta, "FULLTEXT") && (regularAddDrop || c.RebuildsTable) {
		return DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true,
				Notes: "Table with a FULLTEXT index: adding/dropping a column or rebuilding the table is COPY."},
			"The table has a FULLTEXT index: adding or dropping a column, or any change that rebuilds the table, cannot run INSTANT or INPLACE (MySQL ERROR 1846); the table is copied with writes blocked."
	}
	if tableHasIndexType(meta, "SPATIAL") && c.Algorithm == AlgoInplace && c.RebuildsTable &&
		lockCost(string(c.Lock)) < lockCost(string(LockShared)) {
		c.Lock = LockShared
		c.Notes = "Table with a SPATIAL index: the rebuild needs LOCK=SHARED."
		return c, spatialRebuildWarning
	}
	return c, ""
}

const spatialRebuildWarning = "The table has a SPATIAL index: rebuilding it blocks writes (LOCK=NONE is rejected with ERROR 1846)."

// nullabilityChangeRebuilds reports whether a MODIFY/CHANGE keeps the base type of column
// col but flips it between NULL and NOT NULL: MySQL then rebuilds the table INPLACE.
// newNullable nil (no NULL/NOT NULL written) is treated as "no change". That is a known
// gap: MySQL then makes the column NULL (and rebuilds); see issue #84.
func nullabilityChangeRebuilds(meta *mysql.TableMetadata, col, newType string, newNullable *bool) bool {
	if meta == nil || newNullable == nil || newType == "" {
		return false
	}
	info := findColumnInfo(meta, col)
	if info == nil || normalizeColumnType(info.Type) != normalizeColumnType(newType) {
		return false
	}
	return *newNullable != info.Nullable
}

func nullabilityChangeClassification() DDLClassification {
	return DDLClassification{Algorithm: AlgoInplace, Lock: LockNone, RebuildsTable: true,
		Notes: "Nullability change (NULL ↔ NOT NULL) with same base type: INPLACE with table rebuild, concurrent DML allowed."}
}

// subsequentFulltextIndex: only the first FULLTEXT index of a table rebuilds it (to add
// FTS_DOC_ID); on a table that already has one, ADD FULLTEXT INDEX runs INPLACE with
// LOCK=SHARED and no rebuild (verified on 8.0.28, 8.0.46, 8.4.13, issue #79).
func subsequentFulltextIndex(c DDLClassification, meta *mysql.TableMetadata) DDLClassification {
	if c.Algorithm == AlgoInplace && tableHasIndexType(meta, "FULLTEXT") {
		c.RebuildsTable = false
		c.Notes = "ADD FULLTEXT INDEX on a table that already has one: INPLACE with SHARED lock, no rebuild (writes blocked)."
	}
	return c
}

// tableHasIndexType reports whether the table has an index of the given type (e.g. FULLTEXT).
func tableHasIndexType(meta *mysql.TableMetadata, idxType string) bool {
	if meta == nil {
		return false
	}
	for _, ix := range meta.Indexes {
		if strings.EqualFold(ix.Type, idxType) {
			return true
		}
	}
	return false
}

// plainIndex reports whether name is a known non-unique BTREE index of the table.
func plainIndex(meta *mysql.TableMetadata, name string) bool {
	if meta == nil {
		return false
	}
	for _, ix := range meta.Indexes {
		if strings.EqualFold(ix.Name, name) {
			t := strings.ToUpper(ix.Type)
			return ix.NonUnique && (t == "" || t == "BTREE")
		}
	}
	return false
}

// tableHasVirtualColumn reports whether the table metadata has a VIRTUAL generated column.
func tableHasVirtualColumn(meta *mysql.TableMetadata) bool {
	if meta == nil {
		return false
	}
	for _, col := range meta.Columns {
		if col.IsVirtualGenerated {
			return true
		}
	}
	return false
}

// firstUnsafeDefaultFunc returns the first nondeterministic default function recorded by
// the parser on any ADD COLUMN sub-operation (single-op ALTERs also populate
// SubOperations), or "" if there is none.
func firstUnsafeDefaultFunc(subOps []parser.SubOperation) string {
	for _, s := range subOps {
		if s.Op == parser.AddColumn && s.UnsafeDefaultFunc != "" {
			return s.UnsafeDefaultFunc
		}
	}
	return ""
}

// unsafeFuncDisplay renders a parser function name (lowercase, e.g. "uuid") as "UUID()".
func unsafeFuncDisplay(fn string) string {
	return strings.ToUpper(fn) + "()"
}

// unsafeDefaultWarning explains why ADD COLUMN ... DEFAULT (<fn>) is rejected and how to
// rewrite it. Behavior verified on MySQL 8.0.28, 8.0.46 and 8.4.13 (issue #60).
func unsafeDefaultWarning(fn string) string {
	if parser.DefaultFuncDisallowed(fn) {
		return fmt.Sprintf(
			"DEFAULT (...) uses %s: MySQL will reject this statement with ERROR 3770 because this function is not allowed in a DEFAULT expression at all, "+
				"on any version or setting. Remove it from the column definition; if existing rows need a value, backfill them in chunks after adding the column.",
			unsafeFuncDisplay(fn))
	}
	older := ""
	switch fn {
	case "user", "current_user", "session_user", "system_user":
		older = "; older 8.0 releases reject it with ERROR 3770 because they do not allow this function in a DEFAULT at all"
	}
	return fmt.Sprintf(
		"DEFAULT (...) uses %s: MySQL will reject this statement with ERROR 1674 (unsafe for replication)%s. "+
			"This happens with any ALGORITHM, even on an empty table and with binary logging off; only binlog_format=STATEMENT accepts it. "+
			"gh-ost and pt-online-schema-change fail the same way. Instead, add the column without this default, "+
			"backfill existing rows in chunks, then set the default with ALTER TABLE ... ALTER COLUMN ... SET DEFAULT (...), which does not touch existing rows.",
		unsafeFuncDisplay(fn), older)
}

// unsafeDefaultRecommendation is the recommendation shown instead of a method when the
// ADD COLUMN default makes MySQL reject the statement.
func unsafeDefaultRecommendation(fn string) string {
	if parser.DefaultFuncDisallowed(fn) {
		return fmt.Sprintf("Do not run this ALTER as written: MySQL does not allow %s in a DEFAULT expression. Remove it from the column definition.", unsafeFuncDisplay(fn))
	}
	return fmt.Sprintf(
		"Do not run this ALTER as written: MySQL rejects it because the DEFAULT uses %s. "+
			"Rewrite it in three steps: (1) ADD COLUMN without that default, (2) backfill existing rows in chunks, "+
			"(3) ALTER TABLE ... ALTER COLUMN ... SET DEFAULT (...).",
		unsafeFuncDisplay(fn))
}

// defaultExprWarning explains why ADD COLUMN ... DEFAULT (expr) cannot run online.
const defaultExprWarning = "ADD COLUMN with an expression default (DEFAULT (...)): MySQL rejects ALGORITHM=INSTANT and INPLACE for this and copies the whole table, evaluating the expression for every existing row. Writes are blocked during the copy."

// defaultExprClassification is the classification for ADD COLUMN with an expression
// default: COPY with SHARED lock and a full table rebuild, on every 8.0/8.4 version.
func defaultExprClassification() DDLClassification {
	return DDLClassification{
		Algorithm:     AlgoCopy,
		Lock:          LockShared,
		RebuildsTable: true,
		Notes:         "ADD COLUMN with an expression default requires COPY: MySQL must evaluate the DEFAULT expression for every existing row. Reads allowed, writes blocked during the copy.",
	}
}

// aggregateMultipleOps classifies a MULTIPLE_OPS ALTER TABLE by applying live-metadata
// refinements to each sub-operation and returning the most restrictive combined result,
// per-sub-op results, and any per-sub-op warnings.
//
// Algorithm precedence (most to least restrictive): COPY > INPLACE > INSTANT
// Lock precedence (most to least restrictive): EXCLUSIVE > SHARED > NONE
func aggregateMultipleOps(subOps []parser.SubOperation, meta *mysql.TableMetadata, fkChecksDisabled bool, v mysql.ServerVersion) (DDLClassification, []SubOpResult, []string) {
	algoPriority := map[Algorithm]int{AlgoInstant: 0, AlgoInplace: 1, AlgoCopy: 2}
	lockPriority := map[LockLevel]int{LockNone: 0, LockShared: 1, LockExclusive: 2}

	combined := DDLClassification{
		Algorithm: AlgoInstant,
		Lock:      LockNone,
	}

	var subOpResults []SubOpResult
	var allWarnings []string

	// A table default charset change in the same ALTER can be inherited by a moved column
	// that does not name its own charset/collation: the reorder cannot be proven cheap.
	tableCharsetChanges := false
	for _, s := range subOps {
		if s.Op == parser.ChangeCharset || s.Op == parser.ConvertCharset || s.ChangesTableCharset {
			tableCharsetChanges = true
		}
	}

	for _, subOp := range subOps {
		cls, warnings := classifySubOp(subOp, meta, fkChecksDisabled, v)
		if tableCharsetChanges && subOp.IsFirstAfter && (subOp.Op == parser.ModifyColumn || subOp.Op == parser.ChangeColumn) {
			cls = DDLClassification{Algorithm: AlgoCopy, Lock: LockShared, RebuildsTable: true,
				Notes: "Column reorder together with a table charset change: COPY."}
		}
		subOpResults = append(subOpResults, SubOpResult{Op: subOp.Op, Classification: cls})
		allWarnings = append(allWarnings, warnings...)

		if algoPriority[cls.Algorithm] > algoPriority[combined.Algorithm] {
			combined.Algorithm = cls.Algorithm
		}
		if lockPriority[cls.Lock] > lockPriority[combined.Lock] {
			combined.Lock = cls.Lock
		}
		if cls.RebuildsTable {
			combined.RebuildsTable = true
		}
	}

	// INSTANT only applies when every operation supports it (issue #63). When the statement
	// runs INPLACE, an INSTANT ADD/DROP of a regular column falls back to INPLACE with a table
	// rebuild; other INSTANT operations (defaults, renames, ENUM append, virtual columns) run
	// INPLACE without a rebuild. Verified on 8.0.28, 8.0.29, 8.0.46 and 8.4.13.
	// COPY always builds a new table: under COPY an INSTANT sub-operation is shown as COPY +
	// rebuild. Non-INSTANT sub-operations keep their own verdict, so the breakdown still
	// shows which operation forces the algorithm.
	switch combined.Algorithm {
	case AlgoInplace:
		for i := range subOpResults {
			c := &subOpResults[i].Classification
			if c.Algorithm != AlgoInstant {
				continue
			}
			c.Algorithm = AlgoInplace
			if instantFallbackRebuilds(subOps[i], meta) {
				c.RebuildsTable = true
				c.Notes = "Combined with a non-INSTANT operation: INPLACE with a table rebuild."
				combined.RebuildsTable = true
			} else {
				c.Notes = "Combined with a non-INSTANT operation: INPLACE, no table rebuild."
			}
		}
	case AlgoCopy:
		combined.RebuildsTable = true
		for i := range subOpResults {
			c := &subOpResults[i].Classification
			if c.Algorithm == AlgoInstant {
				c.Algorithm = AlgoCopy
				c.Lock = combined.Lock
				c.RebuildsTable = true
				c.Notes = "Combined with an operation that requires COPY: the whole table is copied."
			}
		}
	}

	combined.Notes = "Combined algorithm and lock derived from the most restrictive sub-operation."
	return combined, subOpResults, allWarnings
}

// instantFallbackRebuilds reports whether an operation that is INSTANT on its own rebuilds
// the table when the ALTER as a whole runs INPLACE: ADD or DROP of a regular (non-virtual)
// column. Without metadata a DROP COLUMN is assumed to rebuild.
func instantFallbackRebuilds(subOp parser.SubOperation, meta *mysql.TableMetadata) bool {
	switch subOp.Op {
	case parser.AddColumn:
		return !subOp.OnlyGeneratedColumns
	case parser.DropColumn:
		if col := findColumnInfo(meta, subOp.ColumnName); col != nil {
			return !col.IsVirtualGenerated
		}
		return true
	}
	return false
}

// findColumnType returns the type string for a column by name, or empty if not found.
func findColumnType(columns []mysql.ColumnInfo, name string) string {
	for _, col := range columns {
		if strings.EqualFold(col.Name, name) {
			return strings.ToLower(col.Type)
		}
	}
	return ""
}

// findColumnInfo returns the ColumnInfo for the named column, or nil if not found.
func findColumnInfo(meta *mysql.TableMetadata, name string) *mysql.ColumnInfo {
	if meta == nil {
		return nil
	}
	for i := range meta.Columns {
		if strings.EqualFold(meta.Columns[i].Name, name) {
			return &meta.Columns[i]
		}
	}
	return nil
}

// buildColumnRollbackSQL generates a MODIFY/CHANGE COLUMN statement that restores
// the original column definition using live metadata.
func buildColumnRollbackSQL(tbl string, op parser.DDLOperation, col *mysql.ColumnInfo, p *parser.ParsedSQL) string {
	def := fmt.Sprintf("`%s` %s", col.Name, col.Type)
	if col.Nullable {
		def += " NULL"
	} else {
		def += " NOT NULL"
	}
	if col.Default != nil {
		def += " DEFAULT " + quoteDefault(*col.Default)
	}

	if op == parser.ChangeColumn {
		// CHANGE renames the column back: new_name -> old_name
		return fmt.Sprintf("ALTER TABLE %s CHANGE COLUMN `%s` %s;", tbl, p.NewColumnName, def)
	}
	return fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN %s;", tbl, def)
}

// quoteDefault returns a SQL-safe representation of a column default value.
func quoteDefault(val string) string {
	upper := strings.ToUpper(val)
	switch {
	case upper == "NULL" || upper == "CURRENT_TIMESTAMP" || upper == "CURRENT_TIMESTAMP()":
		return val
	case strings.HasPrefix(upper, "CURRENT_TIMESTAMP("):
		return val
	default:
		return "'" + strings.ReplaceAll(val, "'", "\\'") + "'"
	}
}

// findColumnCharset returns the effective character set for a column, or empty if not found/not a string type.
func findColumnCharset(columns []mysql.ColumnInfo, name string) string {
	for _, col := range columns {
		if strings.EqualFold(col.Name, name) {
			if col.CharacterSet != nil {
				return *col.CharacterSet
			}
			return ""
		}
	}
	return ""
}

// maxBytesPerChar returns the maximum bytes per character for a MySQL charset.
// Returns 4 (utf8mb4) as a safe default for unknown charsets.
func maxBytesPerChar(charset string) int {
	switch strings.ToLower(charset) {
	case "ascii", "latin1", "latin2", "latin5", "latin7", "armscii8",
		"cp850", "cp852", "cp866", "cp1250", "cp1251", "cp1256", "cp1257",
		"dec8", "greek", "hebrew", "hp8", "keybcs2", "koi8r", "koi8u",
		"macce", "macroman", "swe7", "tis620", "binary":
		return 1
	case "gbk", "gb2312", "big5", "sjis", "cp932", "euckr", "ucs2", "utf16le":
		return 2
	case "ujis", "eucjpms", "utf8", "utf8mb3":
		return 3
	case "utf8mb4", "utf32", "utf16", "gb18030":
		return 4
	default:
		return 4 // conservative default
	}
}

// varcharLengthPrefixBytes returns the number of bytes used for the VARCHAR length prefix
// (1 if maxBytes ≤ 255, else 2).
func varcharLengthPrefixBytes(n int, charset string) int {
	if n*maxBytesPerChar(charset) <= 255 {
		return 1
	}
	return 2
}

// extractVarcharLength parses the length N from a type string like "varchar(50)".
// Returns (n, true) on success, (0, false) otherwise.
func extractVarcharLength(typeStr string) (int, bool) {
	s := strings.TrimSpace(strings.ToLower(typeStr))
	if !strings.HasPrefix(s, "varchar(") || !strings.HasSuffix(s, ")") {
		return 0, false
	}
	inner := s[len("varchar(") : len(s)-1]
	var n int
	if _, err := fmt.Sscanf(inner, "%d", &n); err != nil {
		return 0, false
	}
	return n, true
}

// classifyModifyColumnEnum checks if a MODIFY COLUMN ENUM/SET change is a pure append-at-end.
// MySQL stores ENUM/SET values as integer indexes; appending new members at the end doesn't
// change the mapping for existing rows, so it qualifies for INSTANT (metadata-only).
// Inserting, reordering, or removing members changes the integer mapping → COPY required.
// Returns (classification, true) if INSTANT is safe, (zero, false) otherwise.
func classifyModifyColumnEnum(oldType, newType string) (DDLClassification, bool) {
	oldMembers, oldOK := parseEnumMembers(oldType)
	newMembers, newOK := parseEnumMembers(newType)
	if !oldOK || !newOK {
		return DDLClassification{}, false
	}

	// New list must have more members than the old list.
	if len(newMembers) <= len(oldMembers) {
		return DDLClassification{}, false
	}

	// The old members must appear in the same order at the start of the new list.
	for i, m := range oldMembers {
		if !strings.EqualFold(m, newMembers[i]) {
			return DDLClassification{}, false
		}
	}

	// Check whether the append crosses a storage-size boundary.
	// ENUM: 1 byte for ≤255 members, 2 bytes for >255. Crossing requires a COPY.
	// SET: 1 byte per 8 members (bitmask). (oldCount+7)/8 bytes → if byte count changes, COPY.
	s := strings.TrimSpace(strings.ToLower(oldType))
	oldCount, newCount := len(oldMembers), len(newMembers)
	if strings.HasPrefix(s, "enum(") {
		if oldCount <= 255 && newCount > 255 {
			return DDLClassification{}, false
		}
	} else {
		// SET: storage in bytes = ceil(count/8)
		if (oldCount+7)/8 != (newCount+7)/8 {
			return DDLClassification{}, false
		}
	}

	return DDLClassification{
		Algorithm:     AlgoInstant,
		Lock:          LockNone,
		RebuildsTable: false,
		Notes: fmt.Sprintf(
			"ENUM/SET values appended at the end (%d → %d members): INSTANT, metadata-only. "+
				"Existing rows retain their stored integer representation.",
			len(oldMembers), len(newMembers),
		),
	}, true
}

// parseEnumMembers extracts the member list from a MySQL ENUM or SET type string.
// Handles types like: enum('a','b','c') or set('x','y').
// Returns the member list and true on success, nil and false otherwise.
func parseEnumMembers(typeStr string) ([]string, bool) {
	s := strings.TrimSpace(strings.ToLower(typeStr))
	if (!strings.HasPrefix(s, "enum(") && !strings.HasPrefix(s, "set(")) || !strings.HasSuffix(s, ")") {
		return nil, false
	}

	// Find the opening paren.
	parenIdx := strings.IndexByte(s, '(')
	if parenIdx < 0 {
		return nil, false
	}
	inner := s[parenIdx+1 : len(s)-1]

	var members []string
	var current strings.Builder
	inQuote := false
	for _, ch := range inner {
		switch {
		case ch == '\'' && !inQuote:
			inQuote = true
		case ch == '\'' && inQuote:
			members = append(members, current.String())
			current.Reset()
			inQuote = false
		case inQuote:
			current.WriteRune(ch)
		}
	}

	if len(members) == 0 {
		return nil, false
	}
	return members, true
}

// classifyModifyColumnVarchar checks if a MODIFY COLUMN VARCHAR change qualifies for INPLACE.
// Returns the classification and true if INPLACE is possible, (zero, false) otherwise.
// newType must be the base data type only (no NULL/DEFAULT options) — see baseColumnTypeString.
func classifyModifyColumnVarchar(oldType, newType, charset string) (DDLClassification, bool) {
	oldN, oldOK := extractVarcharLength(oldType)
	newN, newOK := extractVarcharLength(newType)
	if !oldOK || !newOK {
		return DDLClassification{}, false
	}

	// Only expansions are INPLACE; shrinking always requires COPY.
	if newN < oldN {
		return DDLClassification{}, false
	}

	// Use utf8mb4 (most restrictive) if charset is unknown.
	if charset == "" {
		charset = "utf8mb4"
	}

	oldPrefix := varcharLengthPrefixBytes(oldN, charset)
	newPrefix := varcharLengthPrefixBytes(newN, charset)

	if oldPrefix != newPrefix {
		// Length prefix tier changed — MySQL must rewrite all rows (COPY).
		return DDLClassification{}, false
	}

	return DDLClassification{
		Algorithm:     AlgoInplace,
		Lock:          LockNone,
		RebuildsTable: false,
		Notes: fmt.Sprintf(
			"VARCHAR extension from %d to %d chars stays within the %d-byte length prefix tier (%s charset, max %d bytes/char). INPLACE, no row rewrite, no lock.",
			oldN, newN, oldPrefix, charset, maxBytesPerChar(charset),
		),
	}, true
}

func validateColumnOperation(input Input, result *Result) {
	p := input.Parsed

	// Helper to check if column exists
	columnExists := func(colName string) bool { // MySQL column names are case-insensitive
		for _, col := range input.Meta.Columns {
			if strings.EqualFold(col.Name, colName) {
				return true
			}
		}
		return false
	}

	switch p.DDLOp {
	case parser.AddColumn:
		if columnExists(p.ColumnName) {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Column '%s' already exists! This ADD COLUMN operation will fail.", p.ColumnName))
			result.Risk = RiskDangerous
		}

	case parser.DropColumn:
		if !columnExists(p.ColumnName) {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Column '%s' does not exist! This DROP COLUMN operation will fail.", p.ColumnName))
			result.Risk = RiskDangerous
		}

	case parser.ModifyColumn:
		if !columnExists(p.ColumnName) {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Column '%s' does not exist! This MODIFY COLUMN operation will fail.", p.ColumnName))
			result.Risk = RiskDangerous
		}

	case parser.ChangeColumn:
		oldExists := columnExists(p.OldColumnName)
		newExists := columnExists(p.NewColumnName)

		if !oldExists {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Source column '%s' does not exist! This CHANGE COLUMN operation will fail.", p.OldColumnName))
			result.Risk = RiskDangerous
		}

		// Only warn about new name if it's different from old name and already exists
		if !strings.EqualFold(p.OldColumnName, p.NewColumnName) && newExists {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Target column name '%s' already exists! This CHANGE COLUMN operation will fail.", p.NewColumnName))
			result.Risk = RiskDangerous
		}

	case parser.RenameColumn:
		if !columnExists(p.OldColumnName) {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Source column '%s' does not exist! This RENAME COLUMN operation will fail.", p.OldColumnName))
			result.Risk = RiskDangerous
		}
		if !strings.EqualFold(p.OldColumnName, p.NewColumnName) && columnExists(p.NewColumnName) {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("Target column name '%s' already exists! This RENAME COLUMN operation will fail.", p.NewColumnName))
			result.Risk = RiskDangerous
		}
	}
}

func applyTopologyWarnings(input Input, result *Result) {
	switch input.Topo.Type {
	case topology.Galera:
		applyGaleraWarnings(input, result)
	case topology.GroupRepl:
		applyGRWarnings(input, result)
	case topology.AsyncReplica, topology.SemiSyncReplica:
		applyReplicationWarnings(input, result)
	case topology.AuroraWriter, topology.AuroraReader:
		applyAuroraWarnings(input, result)
	}

	// RDS-specific advisory: gh-ost needs extra flags on RDS managed MySQL.
	if input.Topo.IsCloudManaged && input.Topo.CloudProvider == "aws-rds" && result.Method == ExecGhost {
		result.ClusterWarnings = append(result.ClusterWarnings,
			"AWS RDS: gh-ost requires --allow-on-master and --assume-rbr flags. Ensure binary logging is enabled and the IAM/DB user has REPLICATION SLAVE privilege.",
		)
	}
}

func applyAuroraWarnings(input Input, result *Result) {
	// Warn if connected to an Aurora read replica — DDL/DML must run on writer.
	if input.Topo.Type == topology.AuroraReader {
		result.ClusterWarnings = append(result.ClusterWarnings,
			"Connected to an Aurora READ REPLICA. DDL and DML must be executed on the writer instance.",
		)
	}

	// gh-ost is incompatible with Aurora: Aurora uses storage-layer replication, not binlog streaming.
	// Override to pt-osc and clear the now-invalid alternative.
	if result.Method == ExecGhost {
		result.ClusterWarnings = append(result.ClusterWarnings,
			"gh-ost is NOT compatible with Aurora MySQL. Aurora uses storage-layer replication instead of MySQL binary log replication. Use pt-online-schema-change instead.",
		)
		result.Method = ExecPtOSC
		result.AlternativeMethod = ""
		result.AlternativeExecutionCommand = ""
		result.MethodRationale = auroraGhostRationale
		result.ExecutionCommand = generatePtOSCCommand(input, false)
	}
}

func applyGaleraWarnings(input Input, result *Result) {
	// DDL: warn about TOI impact
	if result.StatementType == parser.DDL && input.Topo.GaleraOSUMethod == "TOI" {
		if result.Classification.Algorithm != AlgoInstant && result.Method != ExecRewrite {
			result.ClusterWarnings = append(result.ClusterWarnings, fmt.Sprintf(
				"TOI will execute this DDL on ALL %d nodes simultaneously. Consider RSU for large operations: SET wsrep_OSU_method=RSU; then run ALTER on each node individually.",
				input.Topo.GaleraClusterSize,
			))
		}
	}

	// DML: warn about write-set size limit
	if result.StatementType == parser.DML && input.Topo.WsrepMaxWsSize > 0 {
		if result.WriteSetSize > input.Topo.WsrepMaxWsSize {
			result.ClusterWarnings = append(result.ClusterWarnings, fmt.Sprintf(
				"Estimated write-set (~%s) EXCEEDS wsrep_max_ws_size (%s). Transaction WILL be rejected by Galera. Chunking is MANDATORY.",
				humanBytes(result.WriteSetSize), humanBytes(input.Topo.WsrepMaxWsSize),
			))
			result.Risk = RiskDangerous
			result.Method = ExecChunked
		}
	}

	// Flow control warning
	if input.Topo.FlowControlPaused > 0.01 {
		result.ClusterWarnings = append(result.ClusterWarnings, fmt.Sprintf(
			"Flow control paused at %s. Cluster is already under write pressure. Consider waiting or reducing chunk size.",
			input.Topo.FlowControlPausedPct,
		))
	}

	// gh-ost incompatibility: override to pt-osc and remove the now-invalid alternative.
	if result.Method == ExecGhost {
		result.ClusterWarnings = append(result.ClusterWarnings,
			"gh-ost is NOT compatible with Galera/PXC. It relies on binlog streaming which conflicts with Galera writeset replication. Use pt-online-schema-change instead.",
		)
		result.Method = ExecPtOSC
		result.AlternativeMethod = ""
		result.AlternativeExecutionCommand = ""
		result.MethodRationale = ptOSCOnlyRationale
		result.ExecutionCommand = generatePtOSCCommand(input, true)
	}
}

func applyGRWarnings(input Input, result *Result) {
	// Transaction size limit
	if result.StatementType == parser.DML && input.Topo.GRTransactionLimit > 0 {
		if result.WriteSetSize > input.Topo.GRTransactionLimit {
			result.ClusterWarnings = append(result.ClusterWarnings, fmt.Sprintf(
				"Estimated write-set (~%s) EXCEEDS group_replication_transaction_size_limit (%s). Transaction will be rejected. Chunking is MANDATORY.",
				humanBytes(result.WriteSetSize), humanBytes(input.Topo.GRTransactionLimit),
			))
			result.Risk = RiskDangerous
			result.Method = ExecChunked
		}
	}

	// Multi-primary warning for DDL
	if result.StatementType == parser.DDL && input.Topo.GRMode == "MULTI-PRIMARY" {
		result.ClusterWarnings = append(result.ClusterWarnings,
			"Running DDL in multi-primary Group Replication mode. Ensure no conflicting DDL is running on other primaries.",
		)
	}
}

func applyReplicationWarnings(input Input, result *Result) {
	if input.Topo.ReplicaLagSecs != nil && *input.Topo.ReplicaLagSecs > 30 {
		result.ClusterWarnings = append(result.ClusterWarnings, fmt.Sprintf(
			"Replication lag detected: %d seconds. Large operations will increase lag further. Consider chunking with sleep.",
			*input.Topo.ReplicaLagSecs,
		))
	}
}

func generateDDLRollback(input Input, result *Result) {
	db := result.Database
	table := result.Table
	p := input.Parsed
	tbl := fmt.Sprintf("`%s`.`%s`", db, table)

	switch p.DDLOp {
	case parser.AddColumn:
		result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP COLUMN `%s`;", tbl, p.ColumnName)
		if input.Version.SupportsInstantDropColumn() {
			result.RollbackNotes = "DROP COLUMN is INSTANT in your MySQL version."
		} else {
			result.RollbackNotes = "DROP COLUMN uses INPLACE with table rebuild in your MySQL version."
		}

	case parser.DropColumn:
		result.RollbackNotes = "Cannot automatically reverse DROP COLUMN. Restore from backup or recreate the column with original definition from SHOW CREATE TABLE."

	case parser.ModifyColumn, parser.ChangeColumn:
		colName := p.ColumnName
		if p.DDLOp == parser.ChangeColumn {
			colName = p.OldColumnName
		}
		if col := findColumnInfo(input.Meta, colName); col != nil {
			result.RollbackSQL = buildColumnRollbackSQL(tbl, p.DDLOp, col, p)
			result.RollbackNotes = "Reverses column change using the current column definition from live metadata."
		} else {
			result.RollbackNotes = "Cannot determine original column definition. Use SHOW CREATE TABLE to reconstruct."
		}

	case parser.AddIndex:
		result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP INDEX `%s`;", tbl, p.IndexName)
		result.RollbackNotes = "DROP INDEX is INPLACE with no lock. Very fast."

	case parser.AddFulltextIndex:
		result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP INDEX `%s`;", tbl, p.IndexName)
		result.RollbackNotes = "DROP INDEX is INPLACE with no lock."

	case parser.AddSpatialIndex:
		result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP INDEX `%s`;", tbl, p.IndexName)
		result.RollbackNotes = "DROP INDEX is INPLACE with no lock."

	case parser.DropIndex:
		result.RollbackNotes = "Recreate the index using the original definition from SHOW CREATE TABLE."

	case parser.AddPrimaryKey:
		result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP PRIMARY KEY;", tbl)
		result.RollbackNotes = "DROP PRIMARY KEY requires COPY and a SHARED lock. Plan for downtime on large tables."

	case parser.DropPrimaryKey:
		result.RollbackNotes = "Recreate the primary key using the original definition from SHOW CREATE TABLE."

	case parser.AddForeignKey:
		if p.IndexName != "" {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP FOREIGN KEY `%s`;", tbl, p.IndexName)
			result.RollbackNotes = "DROP FOREIGN KEY is INPLACE with no lock."
		} else {
			result.RollbackNotes = "Drop the foreign key using the constraint name from SHOW CREATE TABLE."
		}

	case parser.DropForeignKey:
		result.RollbackNotes = "Recreate the foreign key using the original definition from SHOW CREATE TABLE."

	case parser.AddCheckConstraint:
		if p.IndexName != "" {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s DROP CHECK `%s`;", tbl, p.IndexName)
			result.RollbackNotes = "DROP CHECK is an INPLACE operation."
		} else {
			result.RollbackNotes = "Drop the check constraint using the constraint name from SHOW CREATE TABLE."
		}

	case parser.RenameTable:
		if p.NewTableName != "" {
			result.RollbackSQL = fmt.Sprintf("RENAME TABLE `%s`.`%s` TO %s;", db, p.NewTableName, tbl)
			result.RollbackNotes = "RENAME TABLE is a metadata-only operation. Instant."
		} else {
			result.RollbackNotes = "Reverse the RENAME TABLE with the original and new names swapped."
		}

	case parser.RenameColumn:
		if p.OldColumnName != "" && p.NewColumnName != "" {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s;", tbl, quoteIdent(p.NewColumnName), quoteIdent(p.OldColumnName))
			result.RollbackNotes = "RENAME COLUMN is a metadata-only operation."
		} else {
			result.RollbackNotes = "Reverse the RENAME COLUMN with the original and new names swapped."
		}

	case parser.RenameIndex:
		if p.IndexName != "" && p.NewIndexName != "" {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s RENAME INDEX %s TO %s;", tbl, quoteIdent(p.NewIndexName), quoteIdent(p.IndexName))
			result.RollbackNotes = "RENAME INDEX is a metadata-only operation. Instant."
		} else {
			result.RollbackNotes = "Reverse the RENAME INDEX with the original and new names swapped."
		}

	case parser.ChangeEngine:
		if input.Meta != nil && input.Meta.Engine != "" {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s ENGINE=%s;", tbl, input.Meta.Engine)
			result.RollbackNotes = "Restores the original storage engine. Requires a full table rebuild (COPY)."
		} else {
			result.RollbackNotes = "Revert ENGINE using the original engine from SHOW CREATE TABLE."
		}

	case parser.ChangeRowFormat:
		if input.Meta != nil && input.Meta.RowFormat != "" {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s ROW_FORMAT=%s;", tbl, input.Meta.RowFormat)
			result.RollbackNotes = "Restores the original row format."
		} else {
			result.RollbackNotes = "Revert ROW_FORMAT using the original value from SHOW CREATE TABLE."
		}

	case parser.SetDefault:
		if col := findColumnInfo(input.Meta, p.ColumnName); col != nil && col.Default != nil {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN `%s` SET DEFAULT %s;", tbl, p.ColumnName, quoteDefault(*col.Default))
			result.RollbackNotes = "SET DEFAULT is a metadata-only operation. Instant."
		} else {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN `%s` DROP DEFAULT;", tbl, p.ColumnName)
			result.RollbackNotes = "Drops the default (original column had no default). Metadata-only, instant."
		}

	case parser.DropDefault:
		if col := findColumnInfo(input.Meta, p.ColumnName); col != nil && col.Default != nil {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s ALTER COLUMN `%s` SET DEFAULT %s;", tbl, p.ColumnName, quoteDefault(*col.Default))
			result.RollbackNotes = "Restores the original DEFAULT value. Metadata-only, instant."
		} else {
			result.RollbackNotes = "Cannot determine original default. Use SHOW CREATE TABLE to find it."
		}

	case parser.ChangeAutoIncrement:
		if input.Meta != nil && input.Meta.AutoIncrement > 0 {
			result.RollbackSQL = fmt.Sprintf("ALTER TABLE %s AUTO_INCREMENT=%d;", tbl, input.Meta.AutoIncrement)
			result.RollbackNotes = "Restores the original AUTO_INCREMENT value. Metadata-only, instant."
		} else {
			result.RollbackNotes = "Cannot determine original AUTO_INCREMENT value."
		}

	case parser.CreateTable:
		result.RollbackSQL = fmt.Sprintf("DROP TABLE IF EXISTS %s;", tbl)
		result.RollbackNotes = "WARNING: DROP TABLE is irreversible and destroys all data."

	case parser.ChangeCharset:
		result.RollbackNotes = "Revert the table default character set using the original value from SHOW CREATE TABLE."

	case parser.ConvertCharset:
		result.RollbackNotes = "CONVERT TO CHARACTER SET rewrites all string columns. Revert using the original charset from SHOW CREATE TABLE."

	case parser.ForceRebuild, parser.OptimizeTable:
		result.RollbackNotes = "No rollback needed. This operation rebuilds the table in place without changing its definition."

	case parser.AddPartition:
		result.RollbackNotes = "Reverse with ALTER TABLE ... DROP PARTITION using the partition name."

	case parser.DropPartition:
		result.RollbackNotes = "Cannot reverse DROP PARTITION. Data in the dropped partition is permanently lost."

	case parser.TruncatePartition:
		result.RollbackNotes = "Cannot reverse TRUNCATE PARTITION. Data is permanently lost."

	case parser.ReorganizePartition, parser.RebuildPartition:
		result.RollbackNotes = "Rebuild/reorganize is a structural change. Use SHOW CREATE TABLE to reconstruct the original partitioning."

	case parser.MultipleOps:
		result.RollbackNotes = "Multi-operation ALTER TABLE. Review each sub-operation individually to determine rollback steps."

	default:
		result.RollbackNotes = "Review SHOW CREATE TABLE output to reconstruct the original state."
	}
}

func generateDMLRollback(input Input, result *Result) {
	db := result.Database
	table := result.Table
	ts := time.Now().Format("20060102")

	// Option A: Pre-backup
	backupTable := fmt.Sprintf("%s_backup_%s", table, ts)
	backupSQL := fmt.Sprintf("CREATE TABLE `%s`.`%s` AS\nSELECT * FROM `%s`.`%s`", db, backupTable, db, table)
	if input.Parsed.HasWhere {
		backupSQL += fmt.Sprintf("\nWHERE %s", input.Parsed.WhereClause)
	}
	backupSQL += ";"

	restoreSQL := fmt.Sprintf("INSERT INTO `%s`.`%s`\nSELECT * FROM `%s`.`%s`;", db, table, db, backupTable)

	backupSize := result.AffectedRows * input.Meta.AvgRowLength
	backupDesc := fmt.Sprintf("Create backup table before execution (~%s). Run the backup SQL first, then execute the DML.", humanBytes(backupSize))

	result.RollbackOptions = append(result.RollbackOptions, RollbackOption{
		Label:       "Pre-backup (RECOMMENDED)",
		SQL:         backupSQL + "\n\n-- Restore command:\n" + restoreSQL,
		Description: backupDesc,
	})

	// Option B: Binlog-based
	result.RollbackOptions = append(result.RollbackOptions, RollbackOption{
		Label:       "Point-in-time recovery",
		SQL:         "",
		Description: "Requires binlog_format=ROW and binlog_row_image=FULL. Use mysqlbinlog or my2sql to generate reverse SQL from binary logs.",
	})
}

func generateChunkedScript(input Input, result *Result) {
	// This is a simplified chunked script generator
	// Real implementation would detect the best column to chunk on (usually PK)
	db := result.Database
	table := result.Table
	ts := time.Now().Format("20060102_150405")

	var script strings.Builder
	script.WriteString("-- dbsafe generated chunked script\n")
	fmt.Fprintf(&script, "-- Table: %s.%s\n", db, table)
	fmt.Fprintf(&script, "-- Estimated rows: %d\n", result.AffectedRows)
	fmt.Fprintf(&script, "-- Chunk size: %d\n", input.ChunkSize)
	fmt.Fprintf(&script, "-- Generated: %s\n\n", time.Now().Format(time.RFC3339))

	fmt.Fprintf(&script, "SET @batch_size = %d;\n", input.ChunkSize)
	script.WriteString("SET @sleep_time = 0.5;\n\n")

	script.WriteString("-- Loop: execute in batches\n")
	script.WriteString("-- Adjust @batch_size and @sleep_time as needed\n")

	switch input.Parsed.DMLOp {
	case parser.Delete:
		fmt.Fprintf(&script, `
SET @affected = 1;
WHILE @affected > 0 DO
    DELETE FROM %s.%s
    WHERE %s
    LIMIT @batch_size;
    
    SET @affected = ROW_COUNT();
    SELECT CONCAT('Deleted ', @affected, ' rows') AS progress;
    
    DO SLEEP(@sleep_time);
END WHILE;
`, "`"+db+"`", "`"+table+"`", input.Parsed.WhereClause)

	case parser.Update:
		script.WriteString("-- UPDATE chunking requires a primary key column.\n")
		script.WriteString("-- Use the PK to iterate in ranges.\n")
		script.WriteString("-- Example pattern (adjust for your PK column):\n\n")
		fmt.Fprintf(&script, `
SET @min_id = (SELECT MIN(id) FROM %s.%s WHERE %s);
SET @max_id = (SELECT MAX(id) FROM %s.%s WHERE %s);
SET @current = @min_id;

WHILE @current <= @max_id DO
    -- Replace this with your actual UPDATE statement
    -- %s
    -- AND id BETWEEN @current AND @current + @batch_size - 1;
    
    SET @current = @current + @batch_size;
    DO SLEEP(@sleep_time);
END WHILE;
`, "`"+db+"`", "`"+table+"`", input.Parsed.WhereClause,
			"`"+db+"`", "`"+table+"`", input.Parsed.WhereClause,
			input.Parsed.RawSQL)
	}

	result.GeneratedScript = script.String()
	result.ScriptPath = fmt.Sprintf("./dbsafe-plan-%s-%s-%s.sql", table, strings.ToLower(string(input.Parsed.DMLOp)), ts)
}

// estimateDiskSpace returns the additional disk space needed for a DDL operation,
// or nil if no significant extra space is required (INSTANT algorithm or table < 100 MB).
// Must be called after applyTopologyWarnings so that the final Method is reflected.
func estimateDiskSpace(input Input, result *Result) *DiskSpaceEstimate {
	// MySQL rejects the statement (issue #60): no copy will ever be made.
	if result.Method == ExecRewrite {
		return nil
	}
	const threshold = 100 * 1024 * 1024 // 100 MB

	// INSTANT algorithm needs no extra disk space
	if result.Classification.Algorithm == AlgoInstant {
		return nil
	}

	// gh-ost and pt-osc both create a full shadow table during migration
	if result.Method == ExecGhost {
		total := input.Meta.TotalSize()
		if total < threshold {
			return nil
		}
		return &DiskSpaceEstimate{
			RequiredBytes: total,
			RequiredHuman: humanBytes(total),
			Reason:        "gh-ost creates a full shadow copy of the table during migration",
		}
	}
	if result.Method == ExecPtOSC {
		total := input.Meta.TotalSize()
		if total < threshold {
			return nil
		}
		return &DiskSpaceEstimate{
			RequiredBytes: total,
			RequiredHuman: humanBytes(total),
			Reason:        "pt-online-schema-change creates a full shadow copy of the table during migration",
		}
	}

	// COPY algorithm executed directly: MySQL builds a temp table copy
	if result.Classification.Algorithm == AlgoCopy {
		total := input.Meta.TotalSize()
		if total < threshold {
			return nil
		}
		return &DiskSpaceEstimate{
			RequiredBytes: total,
			RequiredHuman: humanBytes(total),
			Reason:        "COPY algorithm creates a temporary full table copy during the operation",
		}
	}

	// INPLACE with table rebuild: temporary copy is created and swapped in
	if result.Classification.RebuildsTable {
		total := input.Meta.TotalSize()
		if total < threshold {
			return nil
		}
		return &DiskSpaceEstimate{
			RequiredBytes: total,
			RequiredHuman: humanBytes(total),
			Reason:        "INPLACE with table rebuild creates a temporary copy of the table",
		}
	}

	// INPLACE without table rebuild (e.g. ADD INDEX): temp sort files for the new index
	indexLen := input.Meta.IndexLength
	if indexLen < threshold {
		return nil
	}
	return &DiskSpaceEstimate{
		RequiredBytes: indexLen,
		RequiredHuman: humanBytes(indexLen),
		Reason:        "INPLACE index build requires temporary space proportional to the new index size",
	}
}

func humanBytes(b int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
	)
	switch {
	case b >= GB:
		return fmt.Sprintf("%.1f GB", float64(b)/float64(GB))
	case b >= MB:
		return fmt.Sprintf("%.1f MB", float64(b)/float64(MB))
	case b >= KB:
		return fmt.Sprintf("%.1f KB", float64(b)/float64(KB))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatNumber(n int64) string {
	if n >= 1_000_000_000 {
		return fmt.Sprintf("%.1fB", float64(n)/1_000_000_000)
	}
	if n >= 1_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000)
	}
	if n >= 1_000 {
		return fmt.Sprintf("%.1fK", float64(n)/1_000)
	}
	return fmt.Sprintf("%d", n)
}

// extractAlterSpec extracts the ALTER specification from a DDL statement.
// For "ALTER TABLE users ADD COLUMN email VARCHAR(255)", returns "ADD COLUMN email VARCHAR(255)".
func extractAlterSpec(sql string) string {
	// Remove leading/trailing whitespace
	sql = strings.TrimSpace(sql)

	// Find "ALTER TABLE" (case-insensitive)
	alterIdx := strings.Index(strings.ToUpper(sql), "ALTER TABLE")
	if alterIdx == -1 {
		return sql // Return original if not an ALTER TABLE
	}

	// Skip past "ALTER TABLE"
	remaining := sql[alterIdx+11:] // len("ALTER TABLE") = 11
	remaining = strings.TrimSpace(remaining)

	// Find the table name (could be quoted or qualified)
	// Simple approach: find the first space after skipping the table identifier
	// This handles: tablename, `tablename`, db.table, `db`.`table`
	inBacktick := false
	tableEnd := 0
	for i, ch := range remaining {
		if ch == '`' {
			inBacktick = !inBacktick
		} else if !inBacktick && (ch == ' ' || ch == '\t' || ch == '\n') {
			tableEnd = i
			break
		}
	}

	if tableEnd == 0 {
		return "" // Couldn't find table name
	}

	// Return everything after the table name. Explicit ALGORITHM=/LOCK= hints are
	// stripped: gh-ost and pt-osc run their own ALTER on the shadow table, and the
	// hints would defeat (or conflict with) the online migration.
	alterSpec := strings.TrimSpace(remaining[tableEnd:])
	alterSpec = stripAlgorithmLockClauses(strings.TrimRight(alterSpec, ";"))
	return alterSpec
}

// generateGhostCommand generates a gh-ost command for the given DDL.
func generateGhostCommand(input Input) string {
	if input.Connection == nil {
		return "" // Can't generate without connection info
	}

	alterSpec := extractAlterSpec(input.Parsed.RawSQL)
	if alterSpec == "" {
		return ""
	}

	var cmd strings.Builder
	cmd.WriteString("gh-ost \\\n")
	fmt.Fprintf(&cmd, "  --user=\"%s\" \\\n", input.Connection.User)

	if input.Connection.Socket != "" {
		fmt.Fprintf(&cmd, "  --socket=\"%s\" \\\n", input.Connection.Socket)
	} else {
		fmt.Fprintf(&cmd, "  --host=\"%s\" \\\n", input.Connection.Host)
		fmt.Fprintf(&cmd, "  --port=%d \\\n", input.Connection.Port)
	}

	fmt.Fprintf(&cmd, "  --database=\"%s\" \\\n", input.Parsed.Database)
	fmt.Fprintf(&cmd, "  --table=\"%s\" \\\n", input.Parsed.Table)
	fmt.Fprintf(&cmd, "  --alter=\"%s\" \\\n", alterSpec)
	cmd.WriteString("  --assume-rbr \\\n")
	cmd.WriteString("  --cut-over=default \\\n")
	cmd.WriteString("  --exact-rowcount \\\n")
	cmd.WriteString("  --concurrent-rowcount \\\n")
	cmd.WriteString("  --default-retries=120 \\\n")
	cmd.WriteString("  --panic-flag-file=/tmp/ghost.panic.flag \\\n")
	cmd.WriteString("  --postpone-cut-over-flag-file=/tmp/ghost.postpone.flag \\\n")
	cmd.WriteString("  --execute")

	return cmd.String()
}

// generatePtOSCCommand generates a pt-online-schema-change command for the given DDL.
func generatePtOSCCommand(input Input, isGalera bool) string {
	if input.Connection == nil {
		return "" // Can't generate without connection info
	}

	alterSpec := extractAlterSpec(input.Parsed.RawSQL)
	if alterSpec == "" {
		return ""
	}

	var cmd strings.Builder
	cmd.WriteString("pt-online-schema-change \\\n")

	// Build DSN
	var dsn string
	if input.Connection.Socket != "" {
		dsn = fmt.Sprintf("S=%s", input.Connection.Socket)
	} else {
		dsn = fmt.Sprintf("h=%s,P=%d", input.Connection.Host, input.Connection.Port)
	}
	dsn += fmt.Sprintf(",u=%s", input.Connection.User)
	database := input.Connection.Database
	if database == "" {
		database = input.Parsed.Database
	}
	dsn += fmt.Sprintf(",D=%s,t=%s", database, input.Parsed.Table)

	fmt.Fprintf(&cmd, "  %s \\\n", dsn)
	fmt.Fprintf(&cmd, "  --alter \"%s\" \\\n", alterSpec)
	cmd.WriteString("  --execute \\\n")
	cmd.WriteString("  --chunk-size=1000 \\\n")
	cmd.WriteString("  --chunk-time=0.5 \\\n")
	cmd.WriteString("  --max-load=Threads_running=25 \\\n")
	cmd.WriteString("  --critical-load=Threads_running=50 \\\n")

	// Galera-specific flags
	if isGalera {
		cmd.WriteString("  --max-flow-ctl=0.5 \\\n")
		cmd.WriteString("  --check-plan \\\n")
	}

	cmd.WriteString("  --alter-foreign-keys-method=auto \\\n")
	cmd.WriteString("  --preserve-triggers")

	return cmd.String()
}
