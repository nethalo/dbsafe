package parser

import (
	"fmt"
	"regexp"
	"strings"
	"sync"

	"vitess.io/vitess/go/vt/sqlparser"
)

// Pre-pass regexes for statements Vitess can't parse or loses info from.
var (
	// OPTIMIZE TABLE [NO_WRITE_TO_BINLOG|LOCAL] <tbl>
	reOptimizeTable = regexp.MustCompile(`(?i)^OPTIMIZE\s+(?:NO_WRITE_TO_BINLOG\s+|LOCAL\s+)?TABLE\s+(\S+)`)
	// ALTER TABLESPACE <name> RENAME TO <new_name>
	reAlterTablespace = regexp.MustCompile(`(?i)^ALTER\s+TABLESPACE\s+(\S+)\s+RENAME\s+TO\s+(\S+)`)
)

// StatementType classifies the SQL statement.
type StatementType string

const (
	DDL     StatementType = "DDL"
	DML     StatementType = "DML"
	Unknown StatementType = "UNKNOWN"
)

// DDLOperation enumerates specific DDL operations we analyze.
type DDLOperation string

const (
	AddColumn           DDLOperation = "ADD_COLUMN"
	DropColumn          DDLOperation = "DROP_COLUMN"
	ModifyColumn        DDLOperation = "MODIFY_COLUMN"
	ChangeColumn        DDLOperation = "CHANGE_COLUMN"
	AddIndex            DDLOperation = "ADD_INDEX"
	DropIndex           DDLOperation = "DROP_INDEX"
	AddForeignKey       DDLOperation = "ADD_FOREIGN_KEY"
	DropForeignKey      DDLOperation = "DROP_FOREIGN_KEY"
	AddPrimaryKey       DDLOperation = "ADD_PRIMARY_KEY"
	DropPrimaryKey      DDLOperation = "DROP_PRIMARY_KEY"
	RenameTable         DDLOperation = "RENAME_TABLE"
	ChangeEngine        DDLOperation = "CHANGE_ENGINE"
	ChangeCharset       DDLOperation = "CHANGE_CHARSET"  // ALTER TABLE ... CHARACTER SET = ... (table default only)
	ConvertCharset      DDLOperation = "CONVERT_CHARSET" // ALTER TABLE ... CONVERT TO CHARACTER SET ... (rewrites all columns)
	ChangeRowFormat     DDLOperation = "CHANGE_ROW_FORMAT"
	AddPartition        DDLOperation = "ADD_PARTITION"
	DropPartition       DDLOperation = "DROP_PARTITION"
	ReorganizePartition DDLOperation = "REORGANIZE_PARTITION"
	RebuildPartition    DDLOperation = "REBUILD_PARTITION"
	TruncatePartition   DDLOperation = "TRUNCATE_PARTITION"
	SetDefault          DDLOperation = "SET_DEFAULT"
	DropDefault         DDLOperation = "DROP_DEFAULT"
	RenameIndex         DDLOperation = "RENAME_INDEX"
	RenameColumn        DDLOperation = "RENAME_COLUMN"
	AddFulltextIndex    DDLOperation = "ADD_FULLTEXT_INDEX"
	AddSpatialIndex     DDLOperation = "ADD_SPATIAL_INDEX"
	ChangeAutoIncrement DDLOperation = "CHANGE_AUTO_INCREMENT"
	ForceRebuild        DDLOperation = "FORCE_REBUILD"
	MultipleOps         DDLOperation = "MULTIPLE_OPS"
	CreateTable         DDLOperation = "CREATE_TABLE"
	AddCheckConstraint  DDLOperation = "ADD_CHECK_CONSTRAINT"
	OtherDDL            DDLOperation = "OTHER"

	// Table option operations (metadata-only, INPLACE LOCK=NONE)
	KeyBlockSize    DDLOperation = "KEY_BLOCK_SIZE"
	StatsOption     DDLOperation = "STATS_OPTION"
	TableEncryption DDLOperation = "TABLE_ENCRYPTION"

	// Multi-op combined patterns
	ChangeIndexType   DDLOperation = "CHANGE_INDEX_TYPE"   // DROP INDEX + ADD INDEX (same name)
	ReplacePrimaryKey DDLOperation = "REPLACE_PRIMARY_KEY" // DROP PRIMARY KEY + ADD PRIMARY KEY

	// Statement-level DDL operations (not ALTER TABLE sub-operations)
	OptimizeTable   DDLOperation = "OPTIMIZE_TABLE"   // OPTIMIZE TABLE <tbl>
	AlterTablespace DDLOperation = "ALTER_TABLESPACE" // ALTER TABLESPACE <name> RENAME TO <new>
)

// DMLOperation enumerates DML operations.
type DMLOperation string

const (
	Delete   DMLOperation = "DELETE"
	Update   DMLOperation = "UPDATE"
	Insert   DMLOperation = "INSERT"
	LoadData DMLOperation = "LOAD_DATA"
)

// SubOperation holds per-sub-operation details for a multi-op ALTER TABLE.
// Each entry in SubOperations corresponds to one clause in the compound ALTER.
type SubOperation struct {
	Op                DDLOperation
	ColumnName        string   // ADD/DROP/MODIFY/CHANGE COLUMN (new name for CHANGE)
	OldColumnName     string   // CHANGE/RENAME COLUMN original name
	NewColumnName     string   // RENAME COLUMN new name
	NewColumnType     string   // CHANGE/MODIFY COLUMN base type
	NewColumnCharset  string   // MODIFY/CHANGE COLUMN explicit CHARACTER SET
	NewColumnNullable *bool    // MODIFY/CHANGE COLUMN NULL/NOT NULL
	IsFirstAfter      bool     // ADD/MODIFY/CHANGE COLUMN ... FIRST|AFTER
	IndexName         string   // ADD/DROP INDEX, ADD FK, RENAME INDEX
	IndexColumns      []string // ADD PRIMARY KEY / ADD INDEX columns
	IsUniqueIndex     bool     // ADD UNIQUE KEY/INDEX
	HasAutoIncrement  bool     // ADD/MODIFY/CHANGE COLUMN ... AUTO_INCREMENT
	HasNotNull        bool     // ADD COLUMN ... NOT NULL
	HasDefaultExpr    bool     // ADD COLUMN ... DEFAULT (expr) on any added column
	UnsafeDefaultFunc string   // ADD COLUMN ... DEFAULT (expr) calling a function MySQL rejects there (lowercase name, e.g. "uuid"); "" if none. See DefaultFuncDisallowed.
	IsGeneratedStored bool     // ADD/MODIFY/CHANGE ... AS (...) STORED
	IsGeneratedColumn bool     // ADD/MODIFY/CHANGE ... AS (...) expression
	NewEngine         string   // ENGINE=<name>
	CheckExpr         string   // ADD CONSTRAINT CHECK (expr)

	// OnlyGeneratedColumns: ADD COLUMN where every added column is a VIRTUAL generated column.
	// The zero value (false) means "at least one regular column", the safe default.
	OnlyGeneratedColumns bool
	// HasVirtualColumn: ADD COLUMN where at least one added column is a VIRTUAL generated column.
	HasVirtualColumn bool
	// VirtualColumnNames: names of every VIRTUAL generated column added by an ADD COLUMN.
	VirtualColumnNames []string

	// NewColumnCollation: MODIFY/CHANGE COLUMN explicit COLLATE clause (lowercase), "" if none.
	NewColumnCollation string
	// NewColumnBinary: MODIFY/CHANGE COLUMN has the BINARY attribute (binary collation of the charset).
	NewColumnBinary bool
	// ChangesTableCharset: a table-options group that sets CHARSET/CHARACTER SET/COLLATE,
	// whatever option the group is classified by (e.g. ENGINE=InnoDB DEFAULT CHARSET=latin1).
	ChangesTableCharset bool
}

// ParsedSQL holds the result of parsing a SQL statement.
type ParsedSQL struct {
	Type               StatementType
	RawSQL             string
	Database           string // extracted from qualified table name if present
	Table              string
	DDLOp              DDLOperation
	DMLOp              DMLOperation
	WhereClause        string // for DML: the WHERE as string
	HasWhere           bool
	ColumnName         string         // for ADD/DROP/MODIFY COLUMN
	OldColumnName      string         // for CHANGE COLUMN
	NewColumnName      string         // for CHANGE COLUMN
	NewColumnType      string         // for CHANGE/MODIFY COLUMN: the new column type (e.g. "decimal(14,4)")
	NewColumnCharset   string         // for MODIFY/CHANGE COLUMN: explicit CHARACTER SET clause if present (lowercase)
	NewColumnNullable  *bool          // for MODIFY/CHANGE COLUMN: nil=unspecified, *true=NULL, *false=NOT NULL
	ColumnDef          string         // full column definition for ADD COLUMN
	IsFirstAfter       bool           // ADD/MODIFY/CHANGE COLUMN ... FIRST or AFTER
	IndexName          string         // for ADD/DROP INDEX
	HasNotNull         bool           // ADD COLUMN ... NOT NULL
	HasDefault         bool           // ADD COLUMN ... DEFAULT
	HasDefaultExpr     bool           // ADD COLUMN ... DEFAULT (expr): parenthesized expression default, forces COPY
	HasAutoIncrement   bool           // ADD/MODIFY/CHANGE COLUMN ... AUTO_INCREMENT
	IsGeneratedStored  bool           // ADD/MODIFY/CHANGE COLUMN ... AS (...) STORED
	IsGeneratedColumn  bool           // ADD/MODIFY/CHANGE COLUMN has an AS (...) expression (STORED or VIRTUAL)
	SubOperations      []SubOperation // for multi-op ALTER TABLE: per-sub-op details
	TablespaceName     string         // for ALTER TABLESPACE
	NewTablespaceName  string         // for ALTER TABLESPACE ... RENAME TO
	IndexColumns       []string       // for ADD PRIMARY KEY / ADD INDEX: the indexed column names
	IsUniqueIndex      bool           // true when ADD UNIQUE KEY/INDEX
	NewEngine          string         // for ENGINE=<name>: the target engine (lowercased)
	CheckExpr          string         // for ADD CONSTRAINT ... CHECK: the check expression
	NewTableName       string         // for RENAME TABLE: the new table name
	NewIndexName       string         // for RENAME INDEX: the new index name
	RequestedAlgorithm string         // explicit ALGORITHM=... clause (lowercase: instant/inplace/copy/default), "" if absent
	RequestedLock      string         // explicit LOCK=... clause (lowercase: none/shared/exclusive/default), "" if absent

	// NewColumnCollation: MODIFY/CHANGE COLUMN explicit COLLATE clause (lowercase), "" if none.
	NewColumnCollation string
	// NewColumnBinary: MODIFY/CHANGE COLUMN has the BINARY attribute (binary collation of the charset).
	NewColumnBinary bool
}

var (
	parserOnce      sync.Once
	globalParser    *sqlparser.Parser
	globalParserErr error
)

func getParser() (*sqlparser.Parser, error) {
	parserOnce.Do(func() {
		globalParser, globalParserErr = sqlparser.New(sqlparser.Options{})
	})
	return globalParser, globalParserErr
}

// splitQualified splits a possibly-qualified name (db.table or table) into (db, name).
func splitQualified(name string) (string, string) {
	name = strings.Trim(name, "`")
	if before, after, ok := strings.Cut(name, "."); ok {
		return strings.Trim(before, "`"), strings.Trim(after, "`")
	}
	return "", name
}

// Parse parses a SQL statement and extracts information needed for analysis.
func Parse(sql string) (*ParsedSQL, error) {
	sql = strings.TrimSpace(sql)
	sql = strings.TrimRight(sql, ";")

	// Pre-pass: OPTIMIZE TABLE — Vitess parses this as OtherAdmin without preserving the table name.
	if m := reOptimizeTable.FindStringSubmatch(sql); m != nil {
		db, table := splitQualified(m[1])
		return &ParsedSQL{
			Type:     DDL,
			RawSQL:   sql,
			DDLOp:    OptimizeTable,
			Database: db,
			Table:    table,
		}, nil
	}

	// Pre-pass: ALTER TABLESPACE ... RENAME TO — Vitess returns a parse error for this statement.
	if m := reAlterTablespace.FindStringSubmatch(sql); m != nil {
		return &ParsedSQL{
			Type:              DDL,
			RawSQL:            sql,
			DDLOp:             AlterTablespace,
			TablespaceName:    strings.Trim(m[1], "`"),
			NewTablespaceName: strings.Trim(m[2], "`"),
		}, nil
	}

	p, err := getParser()
	if err != nil {
		return nil, fmt.Errorf("creating parser: %w", err)
	}

	stmt, err := p.Parse(sql)
	if err != nil {
		return nil, fmt.Errorf("parsing SQL: %w", err)
	}

	result := &ParsedSQL{
		RawSQL: sql,
	}

	switch s := stmt.(type) {
	case *sqlparser.AlterTable:
		result.Type = DDL
		result.Database, result.Table = extractTableName(s.Table)
		classifyAlterTable(s, result)

	case *sqlparser.RenameTable:
		result.Type = DDL
		result.DDLOp = RenameTable
		if len(s.TablePairs) > 0 {
			result.Database, result.Table = extractTableName(s.TablePairs[0].FromTable)
			_, result.NewTableName = extractTableName(s.TablePairs[0].ToTable)
		}

	case *sqlparser.CreateTable:
		result.Type = DDL
		result.DDLOp = CreateTable
		result.Database, result.Table = extractTableName(s.Table)

	case *sqlparser.Delete:
		result.Type = DML
		result.DMLOp = Delete
		if len(s.TableExprs) > 0 {
			result.Database, result.Table = extractFromTableExprs(s.TableExprs)
		}
		extractWhere(s.Where, result)

	case *sqlparser.Update:
		result.Type = DML
		result.DMLOp = Update
		if len(s.TableExprs) > 0 {
			result.Database, result.Table = extractFromTableExprs(s.TableExprs)
		}
		extractWhere(s.Where, result)

	case *sqlparser.Insert:
		result.Type = DML
		result.DMLOp = Insert
		if s.Table != nil {
			if tn, ok := s.Table.Expr.(sqlparser.TableName); ok {
				result.Database, result.Table = extractTableName(tn)
			}
		}

	case *sqlparser.Load:
		result.Type = DML
		result.DMLOp = LoadData
		// Note: Vitess doesn't parse LOAD DATA details, so we can't extract table name

	default:
		result.Type = Unknown
	}

	return result, nil
}

func extractTableName(tn sqlparser.TableName) (string, string) {
	db := tn.Qualifier.String()
	table := tn.Name.String()
	return db, table
}

func extractFromTableExprs(exprs sqlparser.TableExprs) (string, string) {
	for _, expr := range exprs {
		if t, ok := expr.(*sqlparser.AliasedTableExpr); ok {
			if tn, ok := t.Expr.(sqlparser.TableName); ok {
				return extractTableName(tn)
			}
		}
	}
	return "", ""
}

func extractWhere(where *sqlparser.Where, result *ParsedSQL) {
	if where != nil {
		result.WhereClause = sqlparser.String(where.Expr)
		result.HasWhere = true
	}
}

func classifyAlterTable(alter *sqlparser.AlterTable, result *ParsedSQL) {
	// Partition operations live in PartitionSpec, not AlterOptions.
	if alter.PartitionSpec != nil {
		switch alter.PartitionSpec.Action {
		case sqlparser.AddAction:
			result.DDLOp = AddPartition
			return
		case sqlparser.DropAction:
			result.DDLOp = DropPartition
			return
		case sqlparser.ReorganizeAction:
			result.DDLOp = ReorganizePartition
			return
		case sqlparser.RebuildAction:
			result.DDLOp = RebuildPartition
			return
		case sqlparser.TruncateAction:
			result.DDLOp = TruncatePartition
			return
		}
	}

	// Strip ALGORITHM=... / LOCK=... clauses before classification: they are
	// execution hints, not schema-change operations. Without this, a single-op
	// ALTER like "ADD COLUMN c INT, ALGORITHM=INPLACE, LOCK=NONE" would be
	// misclassified as MULTIPLE_OPS with unknown (OTHER) sub-operations.
	opts := make([]sqlparser.AlterOption, 0, len(alter.AlterOptions))
	for _, opt := range alter.AlterOptions {
		switch o := opt.(type) {
		case sqlparser.AlgorithmValue:
			result.RequestedAlgorithm = strings.ToLower(string(o))
		case *sqlparser.LockOption:
			result.RequestedLock = o.Type.ToString()
		default:
			opts = append(opts, opt)
		}
	}

	if len(opts) == 0 {
		result.DDLOp = OtherDDL
		return
	}

	// If multiple operations, check for well-known two-op patterns before falling back.
	if len(opts) > 1 {
		// Pattern: exactly DROP INDEX + ADD INDEX on the same index name → index type change.
		if len(opts) == 2 {
			if indexName, ok := detectDropAddIndexPattern(opts); ok {
				result.DDLOp = ChangeIndexType
				result.IndexName = indexName
				return
			}
			// Pattern: exactly DROP PRIMARY KEY + ADD PRIMARY KEY → primary key replacement.
			if detectDropAddPKPattern(opts) {
				result.DDLOp = ReplacePrimaryKey
				return
			}
		}

		result.DDLOp = MultipleOps
		for _, opt := range opts {
			subOp := extractAlterOpDetails(opt)
			result.SubOperations = append(result.SubOperations, subOp)
			// Propagate AUTO_INCREMENT flag so the analyzer can apply the correct
			// INPLACE+SHARED classification even inside a multi-op ALTER.
			if subOp.HasAutoIncrement {
				result.HasAutoIncrement = true
			}
		}
		return
	}

	// Single operation
	result.DDLOp = classifySingleAlterOp(opts[0])

	// Extract details via the shared helper and populate SubOperations[0].
	subOp := extractAlterOpDetails(opts[0])
	result.SubOperations = []SubOperation{subOp}

	// Copy common fields to top-level ParsedSQL for backward compatibility with
	// all existing single-op analyzer paths.
	result.ColumnName = subOp.ColumnName
	result.OldColumnName = subOp.OldColumnName
	if subOp.Op == RenameColumn {
		result.NewColumnName = subOp.NewColumnName
	}
	result.NewColumnType = subOp.NewColumnType
	result.NewColumnCharset = subOp.NewColumnCharset
	result.NewColumnCollation = subOp.NewColumnCollation
	result.NewColumnBinary = subOp.NewColumnBinary
	result.NewColumnNullable = subOp.NewColumnNullable
	result.IsFirstAfter = subOp.IsFirstAfter
	result.IndexName = subOp.IndexName
	result.IndexColumns = subOp.IndexColumns
	result.IsUniqueIndex = subOp.IsUniqueIndex
	result.HasAutoIncrement = subOp.HasAutoIncrement
	result.HasNotNull = subOp.HasNotNull
	result.HasDefaultExpr = subOp.HasDefaultExpr
	result.IsGeneratedStored = subOp.IsGeneratedStored
	result.IsGeneratedColumn = subOp.IsGeneratedColumn
	result.NewEngine = subOp.NewEngine
	result.CheckExpr = subOp.CheckExpr

	// Handle fields not in SubOperation (single-op only).
	switch opt := opts[0].(type) {
	case *sqlparser.AddColumns:
		if len(opt.Columns) > 0 {
			col := opt.Columns[0]
			result.ColumnDef = sqlparser.String(col)
			if col.Type.Options != nil && col.Type.Options.Default != nil {
				result.HasDefault = true
			}
		}
	case *sqlparser.ModifyColumn:
		result.ColumnDef = sqlparser.String(opt.NewColDefinition)
	case *sqlparser.ChangeColumn:
		result.NewColumnName = opt.NewColDefinition.Name.String()
		result.ColumnDef = sqlparser.String(opt.NewColDefinition)
	case *sqlparser.RenameTableName:
		_, result.NewTableName = extractTableName(opt.Table)
	case *sqlparser.RenameIndex:
		result.NewIndexName = opt.NewName.String()
	}
}

// hasDefaultExpr reports whether a column definition has an expression default,
// i.e. DEFAULT (...) in parentheses. MySQL treats any parenthesized default as an
// expression — even a literal like DEFAULT (1) — and cannot add such a column with
// ALGORITHM=INSTANT or INPLACE. Unparenthesized literals, NULL, CURRENT_TIMESTAMP
// and NOW() are parsed with DefaultLiteral=true and stay INSTANT.
func hasDefaultExpr(col *sqlparser.ColumnDefinition) bool {
	return col != nil && col.Type != nil && col.Type.Options != nil &&
		col.Type.Options.Default != nil && !col.Type.Options.DefaultLiteral
}

// Functions that make MySQL reject ADD COLUMN ... DEFAULT (expr). Verified on MySQL
// 8.0.28, 8.0.46 and 8.4.13 (issue #60). Accepted there, and therefore not listed:
// NOW()/CURRENT_TIMESTAMP/LOCALTIME/UTC_TIMESTAMP()/CURTIME()/CURRENT_DATE,
// UNIX_TIMESTAMP(), CONNECTION_ID(), DATABASE()/SCHEMA(), CURRENT_ROLE(),
// STATEMENT_DIGEST(), PS_CURRENT_THREAD_ID(), JSON_OBJECT().
var (
	// nondeterministicDefaultFuncs: ERROR 1674 ("unsafe ... may return a different value on
	// the replica") under ROW/MIXED binlog format, even with log_bin=OFF and on an empty
	// table; RAND is rejected even with a seed. On 8.0.28 the USER family gives ERROR 3770.
	nondeterministicDefaultFuncs = map[string]bool{
		"uuid": true, "uuid_short": true, "rand": true, "random_bytes": true, "sysdate": true,
		"user": true, "current_user": true, "session_user": true, "system_user": true,
	}
	// disallowedDefaultFuncs: ERROR 3770 ("Default value expression ... contains a
	// disallowed function") on every version and binlog setting.
	disallowedDefaultFuncs = map[string]bool{
		"sleep": true, "benchmark": true, "version": true, "icu_version": true,
		"last_insert_id": true, "found_rows": true, "row_count": true, "load_file": true,
		"get_lock": true, "release_lock": true, "is_free_lock": true, "is_used_lock": true, "release_all_locks": true,
		"source_pos_wait": true, "master_pos_wait": true,
	}
)

// DefaultFuncDisallowed reports whether a function name recorded in UnsafeDefaultFunc is
// never allowed in a DEFAULT expression (ERROR 3770), as opposed to being rejected as
// nondeterministic (ERROR 1674).
func DefaultFuncDisallowed(name string) bool {
	return disallowedDefaultFuncs[name]
}

// unsafeDefaultFunc returns the lowercase name of the first function MySQL rejects in an
// ADD COLUMN default expression, or "" if there is none. It walks the parsed expression,
// so a string literal such as 'rand()' never matches. Schema-qualified calls such as
// mydb.rand() are stored functions, not these built-ins, so they are not reported here;
// MySQL rejects stored functions in a DEFAULT for its own reason, which dbsafe does not
// detect (it cannot tell an unqualified stored function from a built-in).
func unsafeDefaultFunc(expr sqlparser.Expr) string {
	if expr == nil {
		return ""
	}
	found := ""
	// The visitor never returns an error, so Walk cannot fail here.
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if found != "" {
			return false, nil
		}
		var name string
		switch n := node.(type) {
		case *sqlparser.FuncExpr:
			if n.Qualifier.IsEmpty() {
				name = n.Name.Lowered()
			}
		case *sqlparser.CurTimeFuncExpr: // SYSDATE is parsed with NOW() and friends
			name = n.Name.Lowered()
		case *sqlparser.LockingFunc: // GET_LOCK, RELEASE_LOCK, IS_FREE_LOCK, IS_USED_LOCK, RELEASE_ALL_LOCKS
			name = strings.ToLower(n.Type.ToString())
		}
		if nondeterministicDefaultFuncs[name] || disallowedDefaultFuncs[name] {
			found = name
			return false, nil
		}
		return true, nil
	}, expr)
	return found
}

// extractAlterOpDetails classifies a single ALTER TABLE option and extracts all
// per-op metadata into a SubOperation. Used for both multi-op and single-op paths.
func extractAlterOpDetails(opt sqlparser.AlterOption) SubOperation {
	subOp := SubOperation{Op: classifySingleAlterOp(opt)}

	switch o := opt.(type) {
	case *sqlparser.AddColumns:
		if len(o.Columns) > 0 {
			col := o.Columns[0]
			subOp.ColumnName = col.Name.String()
			if col.Type.Options != nil {
				if col.Type.Options.Null != nil && !*col.Type.Options.Null {
					subOp.HasNotNull = true
				}
				if col.Type.Options.Autoincrement {
					subOp.HasAutoIncrement = true
				}
				if col.Type.Options.As != nil {
					subOp.IsGeneratedColumn = true
					if col.Type.Options.Storage == sqlparser.StoredStorage {
						subOp.IsGeneratedStored = true
					}
				}
			}
			if o.First || o.After != nil {
				subOp.IsFirstAfter = true
			}
		}
		// ADD COLUMN (v INT AS (...) VIRTUAL, n INT): the flags above come from the first
		// column only; a regular or STORED column later in the list still rebuilds (#63).
		subOp.OnlyGeneratedColumns = len(o.Columns) > 0
		for _, col := range o.Columns {
			opts := col.Type.Options
			if opts == nil || opts.As == nil {
				subOp.OnlyGeneratedColumns = false
				continue
			}
			if opts.Storage == sqlparser.StoredStorage {
				subOp.OnlyGeneratedColumns = false
				subOp.IsGeneratedColumn = true
				subOp.IsGeneratedStored = true
			} else {
				subOp.HasVirtualColumn = true
				subOp.VirtualColumnNames = append(subOp.VirtualColumnNames, col.Name.String())
			}
		}
		// Check every column: ADD COLUMN (a INT, b JSON DEFAULT (...)) puts the
		// expression on a later column, and MySQL still requires COPY.
		for _, col := range o.Columns {
			if hasDefaultExpr(col) {
				subOp.HasDefaultExpr = true
				if fn := unsafeDefaultFunc(col.Type.Options.Default); fn != "" && subOp.UnsafeDefaultFunc == "" {
					subOp.UnsafeDefaultFunc = fn
				}
			}
		}

	case *sqlparser.DropColumn:
		subOp.ColumnName = o.Name.Name.String()

	case *sqlparser.ModifyColumn:
		subOp.ColumnName = o.NewColDefinition.Name.String()
		if o.NewColDefinition.Type != nil {
			subOp.NewColumnType = baseColumnTypeString(o.NewColDefinition.Type)
			if o.NewColDefinition.Type.Charset.Name != "" {
				subOp.NewColumnCharset = strings.ToLower(o.NewColDefinition.Type.Charset.Name)
			}
			subOp.NewColumnBinary = o.NewColDefinition.Type.Charset.Binary
			if o.NewColDefinition.Type.Options != nil {
				subOp.NewColumnNullable = o.NewColDefinition.Type.Options.Null
				subOp.NewColumnCollation = strings.ToLower(o.NewColDefinition.Type.Options.Collate)
				subOp.HasAutoIncrement = o.NewColDefinition.Type.Options.Autoincrement
				if o.NewColDefinition.Type.Options.As != nil {
					subOp.IsGeneratedColumn = true
					if o.NewColDefinition.Type.Options.Storage == sqlparser.StoredStorage {
						subOp.IsGeneratedStored = true
					}
				}
			}
		}
		if o.First || o.After != nil {
			subOp.IsFirstAfter = true
		}

	case *sqlparser.ChangeColumn:
		subOp.OldColumnName = o.OldColumn.Name.String()
		subOp.ColumnName = o.NewColDefinition.Name.String() // new column name
		if o.NewColDefinition.Type != nil {
			subOp.NewColumnType = baseColumnTypeString(o.NewColDefinition.Type)
			subOp.NewColumnCharset = strings.ToLower(o.NewColDefinition.Type.Charset.Name)
			subOp.NewColumnBinary = o.NewColDefinition.Type.Charset.Binary
			if opts := o.NewColDefinition.Type.Options; opts != nil {
				subOp.NewColumnNullable = opts.Null
				subOp.NewColumnCollation = strings.ToLower(opts.Collate)
				subOp.HasAutoIncrement = opts.Autoincrement
				if opts.As != nil {
					subOp.IsGeneratedColumn = true
					subOp.IsGeneratedStored = opts.Storage == sqlparser.StoredStorage
				}
			}
		}
		if o.First || o.After != nil {
			subOp.IsFirstAfter = true // column reorder (issue #65)
		}

	case *sqlparser.AddIndexDefinition:
		subOp.IndexName = o.IndexDefinition.Info.Name.String()
		subOp.IsUniqueIndex = o.IndexDefinition.Info.Type == sqlparser.IndexTypeUnique
		for _, col := range o.IndexDefinition.Columns {
			if !col.Column.IsEmpty() {
				subOp.IndexColumns = append(subOp.IndexColumns, col.Column.String())
			}
		}

	case *sqlparser.DropKey:
		subOp.IndexName = o.Name.String()

	case *sqlparser.AddConstraintDefinition:
		if chk, ok := o.ConstraintDefinition.Details.(*sqlparser.CheckConstraintDefinition); ok {
			subOp.CheckExpr = sqlparser.String(chk.Expr)
		} else {
			subOp.IndexName = o.ConstraintDefinition.Name.String()
		}

	case *sqlparser.RenameIndex:
		subOp.IndexName = o.OldName.String()

	case *sqlparser.RenameColumn:
		if o.OldName != nil && o.NewName != nil {
			subOp.OldColumnName = o.OldName.Name.String()
			subOp.ColumnName = subOp.OldColumnName
			subOp.NewColumnName = o.NewName.Name.String()
		}

	case sqlparser.TableOptions:
		for _, tableOpt := range o {
			switch strings.ToUpper(tableOpt.Name) {
			case "ENGINE":
				if tableOpt.String != "" && subOp.NewEngine == "" {
					subOp.NewEngine = strings.ToLower(tableOpt.String)
				}
			case "CHARSET", "CHARACTER SET", "CHAR SET", "COLLATE":
				subOp.ChangesTableCharset = true
			}
		}
	}

	return subOp
}

func classifySingleAlterOp(opt sqlparser.AlterOption) DDLOperation {
	switch opt := opt.(type) {
	case *sqlparser.AddColumns:
		return AddColumn
	case *sqlparser.DropColumn:
		return DropColumn
	case *sqlparser.ModifyColumn:
		return ModifyColumn
	case *sqlparser.ChangeColumn:
		return ChangeColumn
	case *sqlparser.RenameColumn:
		return RenameColumn
	case *sqlparser.AddIndexDefinition:
		switch opt.IndexDefinition.Info.Type {
		case sqlparser.IndexTypePrimary:
			return AddPrimaryKey
		case sqlparser.IndexTypeFullText:
			return AddFulltextIndex
		case sqlparser.IndexTypeSpatial:
			return AddSpatialIndex
		}
		return AddIndex
	case *sqlparser.DropKey:
		switch opt.Type {
		case sqlparser.PrimaryKeyType:
			return DropPrimaryKey
		case sqlparser.ForeignKeyType:
			return DropForeignKey
		default:
			return DropIndex
		}
	case *sqlparser.RenameIndex:
		return RenameIndex
	case *sqlparser.RenameTableName:
		return RenameTable
	case *sqlparser.Force:
		return ForceRebuild
	case *sqlparser.AddConstraintDefinition:
		if _, ok := opt.ConstraintDefinition.Details.(*sqlparser.CheckConstraintDefinition); ok {
			return AddCheckConstraint
		}
		return AddForeignKey
	case *sqlparser.AlterCharset:
		return ConvertCharset
	case *sqlparser.AlterColumn:
		if opt.DropDefault {
			return DropDefault
		}
		if opt.DefaultVal != nil {
			return SetDefault
		}
		return OtherDDL
	case sqlparser.TableOptions:
		for _, tableOpt := range opt {
			switch strings.ToUpper(tableOpt.Name) {
			case "ENGINE":
				return ChangeEngine
			case "ROW_FORMAT":
				return ChangeRowFormat
			case "CHARSET", "CHARACTER SET":
				return ChangeCharset
			case "AUTO_INCREMENT":
				return ChangeAutoIncrement
			case "KEY_BLOCK_SIZE":
				return KeyBlockSize
			case "STATS_PERSISTENT", "STATS_SAMPLE_PAGES", "STATS_AUTO_RECALC":
				return StatsOption
			case "ENCRYPTION":
				return TableEncryption
			}
		}
		return OtherDDL
	default:
		return OtherDDL
	}
}

// detectDropAddIndexPattern checks whether two alter options form a DROP INDEX + ADD INDEX
// on the same index name (an index type change). Returns the index name and true on match.
func detectDropAddIndexPattern(opts []sqlparser.AlterOption) (string, bool) {
	var dropName, addName string

	for _, opt := range opts {
		switch o := opt.(type) {
		case *sqlparser.DropKey:
			if o.Type != sqlparser.PrimaryKeyType && o.Type != sqlparser.ForeignKeyType {
				dropName = o.Name.String()
			}
		case *sqlparser.AddIndexDefinition:
			info := o.IndexDefinition.Info
			if info.Type != sqlparser.IndexTypePrimary {
				addName = info.Name.String()
			}
		}
	}

	if dropName != "" && addName != "" && strings.EqualFold(dropName, addName) {
		return dropName, true
	}
	return "", false
}

// detectDropAddPKPattern checks whether two alter options form a DROP PRIMARY KEY + ADD PRIMARY KEY.
func detectDropAddPKPattern(opts []sqlparser.AlterOption) bool {
	hasDrop, hasAdd := false, false
	for _, opt := range opts {
		switch o := opt.(type) {
		case *sqlparser.DropKey:
			if o.Type == sqlparser.PrimaryKeyType {
				hasDrop = true
			}
		case *sqlparser.AddIndexDefinition:
			if o.IndexDefinition.Info.Type == sqlparser.IndexTypePrimary {
				hasAdd = true
			}
		}
	}
	return hasDrop && hasAdd
}

// baseColumnTypeString returns only the data type portion of a Vitess ColumnType —
// type keyword + length/scale + UNSIGNED/ZEROFILL + enum values — without column-level
// options (NULL / NOT NULL, DEFAULT, AUTO_INCREMENT, COLLATE, etc.).
//
// This matches the format of INFORMATION_SCHEMA.COLUMNS.COLUMN_TYPE, enabling accurate
// type comparisons in the analyzer (e.g. detecting a true type change vs a rename-only).
func baseColumnTypeString(ct *sqlparser.ColumnType) string {
	if ct == nil {
		return ""
	}
	baseCT := &sqlparser.ColumnType{
		Type:       ct.Type,
		Length:     ct.Length,
		Scale:      ct.Scale,
		Unsigned:   ct.Unsigned,
		Zerofill:   ct.Zerofill,
		EnumValues: ct.EnumValues,
		// Charset omitted: captured separately in NewColumnCharset.
		// Options omitted: NULL/NOT NULL, DEFAULT, AUTO_INCREMENT, etc.
	}
	typeBuf := sqlparser.NewTrackedBuffer(nil)
	baseCT.Format(typeBuf)
	return strings.ToLower(typeBuf.String())
}
