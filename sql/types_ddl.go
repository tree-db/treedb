package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"weak"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

// reservedTypesCollection persists user-defined SQL types (ENUM and composite)
// and table-column user-type bindings across DB restarts.
//
// Document key layout inside _treedb_sql_types (DocumentFormatJSON):
//   - "type:<canonical_name>" -> persistedUserType JSON
//   - "col:<table_name>"      -> persistedTableTypeBindings JSON
//   - "defdep:<table_name>"   -> persistedTableDefaultTypeDeps JSON
const (
	reservedTypesCollection = "_treedb_sql_types"
	typeLookupPrefix        = "\x00pgtype\x00"
	typeTxColLookupPrefix   = "\x00pgtype_txcol\x00"
	typeDefaultDepsPrefix   = "defdep:"

	typeSQLStateInvalidTextRepresentation = "22P02"
	typeSQLStateDuplicateColumn           = "42701"
	typeSQLStateDependentObjects          = "2BP01"
)

// UserTypeKind identifies a user-defined PostgreSQL type kind.
type UserTypeKind string

const (
	UserTypeEnum      UserTypeKind = "enum"
	UserTypeComposite UserTypeKind = "composite"
	UserTypeDomain    UserTypeKind = "domain"
)

// CompositeFieldDef declares one attribute of a composite type.
type CompositeFieldDef struct {
	Name       string `json:"name"`
	TypeName   string `json:"type_name"`
	VectorDims int    `json:"vector_dims,omitempty"`
}

// CreateTypeStmt represents CREATE TYPE [schema.]name AS ENUM (...) or AS (...).
type CreateTypeStmt struct {
	Name       string
	Kind       UserTypeKind
	EnumLabels []string
	Fields     []CompositeFieldDef
}

func (*CreateTypeStmt) stmtNode() {}

// DropTypeStmt represents DROP TYPE [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
type DropTypeStmt struct {
	Names    []string
	IfExists bool
	Cascade  bool
}

func (*DropTypeStmt) stmtNode() {}

type persistedUserType struct {
	Name           string                 `json:"name"`
	Kind           UserTypeKind           `json:"kind"`
	EnumLabels     []string               `json:"enum_labels,omitempty"`
	Fields         []CompositeFieldDef    `json:"fields,omitempty"`
	BaseType       string                 `json:"base_type,omitempty"`
	BaseVectorDims int                    `json:"base_vector_dims,omitempty"`
	StorageType    string                 `json:"storage_type,omitempty"`
	NotNull        bool                   `json:"not_null,omitempty"`
	DefaultExpr    string                 `json:"default_expr,omitempty"`
	DomainChecks   []persistedDomainCheck `json:"domain_checks,omitempty"`
	resolvedParent *persistedUserType     `json:"-"`
}

type persistedTableTypeBindings struct {
	Table   string            `json:"table"`
	Columns map[string]string `json:"columns"` // column name -> canonical user type name
}

type persistedTableDefaultTypeDeps struct {
	Table   string              `json:"table"`
	Columns map[string][]string `json:"columns"` // column name -> sorted canonical user type names referenced by DEFAULT casts
}

func typeErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func normalizeUserTypeName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if strings.HasPrefix(s, "public.") && len(s) > len("public.") {
		return s[len("public."):]
	}
	return s
}

func (p *parser) parseUserTypeName() (string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if p.cur.Kind != TokDot {
		if first == "" {
			return "", fmt.Errorf("%w: type name cannot be empty", ErrSyntax)
		}
		return normalizeUserTypeName(first), nil
	}
	p.advance()
	second, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	if first == "" || second == "" {
		return "", fmt.Errorf("%w: schema-qualified type name cannot have empty parts", ErrSyntax)
	}
	if p.cur.Kind == TokDot {
		return "", fmt.Errorf("%w: improper qualified type name (too many dotted names)", ErrSyntax)
	}
	if strings.EqualFold(first, "public") {
		return normalizeUserTypeName(second), nil
	}
	return normalizeUserTypeName(first + "." + second), nil
}

// parseCreateType parses CREATE TYPE [schema.]name AS ENUM (...) | AS (...). Cursor is on TYPE.
func (p *parser) parseCreateType() (Stmt, error) {
	p.advance() // consume TYPE
	name, err := p.parseUserTypeName()
	if err != nil {
		return nil, err
	}
	if p.cur.Kind == TokEOF || p.cur.Kind == TokSemicolon {
		return nil, fmt.Errorf("%w: shell types (CREATE TYPE without AS) are not supported", ErrUnsupportedSQL)
	}
	if p.cur.Kind == TokLParen {
		return nil, fmt.Errorf("%w: base C-language types (CREATE TYPE name (...)) are not supported", ErrUnsupportedSQL)
	}
	if p.cur.Kind != TokAs {
		return nil, fmt.Errorf("%w: expected AS after CREATE TYPE %s, got %q at offset %d", ErrSyntax, name, p.cur.Raw, p.cur.Pos)
	}
	p.advance() // consume AS

	if p.isIdentWord("ENUM") {
		p.advance()
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		var labels []string
		if p.cur.Kind != TokRParen {
			for {
				if p.cur.Kind != TokString {
					return nil, fmt.Errorf("%w: expected string literal enum label, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
				}
				lbl, err := decodeSQLStringToken(p.cur)
				if err != nil {
					return nil, err
				}
				p.advance()
				labels = append(labels, lbl)
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return &CreateTypeStmt{Name: name, Kind: UserTypeEnum, EnumLabels: labels}, nil
	}

	if p.isIdentWord("RANGE") {
		return nil, fmt.Errorf("%w: range types (CREATE TYPE ... AS RANGE) are not supported", ErrUnsupportedSQL)
	}

	if p.cur.Kind == TokLParen {
		p.advance()
		var fields []CompositeFieldDef
		if p.cur.Kind != TokRParen {
			for {
				fname, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				typeName, vecDims, err := p.parseSQLColumnType()
				if err != nil {
					return nil, err
				}
				if p.isIdentWord("COLLATE") {
					if _, err := p.parseCollateClause(); err != nil {
						return nil, err
					}
				}
				fields = append(fields, CompositeFieldDef{Name: fname, TypeName: typeName, VectorDims: vecDims})
				if p.cur.Kind != TokComma {
					break
				}
				p.advance()
			}
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		return &CreateTypeStmt{Name: name, Kind: UserTypeComposite, Fields: fields}, nil
	}

	if p.cur.Kind == TokEOF {
		return nil, fmt.Errorf("%w: unexpected EOF after CREATE TYPE %s AS", ErrSyntax, name)
	}
	return nil, fmt.Errorf("%w: CREATE TYPE ... AS %s is not supported", ErrUnsupportedSQL, strings.ToUpper(p.cur.Raw))
}

// parseDropType parses DROP TYPE [IF EXISTS] name [, ...] [CASCADE | RESTRICT]. Cursor is on TYPE.
func (p *parser) parseDropType() (Stmt, error) {
	p.advance() // consume TYPE
	stmt := &DropTypeStmt{}
	if p.isIdentWord("IF") {
		p.advance()
		if p.cur.Kind != TokExists {
			return nil, fmt.Errorf("%w: expected EXISTS after IF, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		stmt.IfExists = true
	}
	for {
		name, err := p.parseUserTypeName()
		if err != nil {
			return nil, err
		}
		stmt.Names = append(stmt.Names, name)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if p.isIdentWord("CASCADE") {
		p.advance()
		stmt.Cascade = true
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	return stmt, nil
}

func openOrCreateTypesCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return col, err
	}
	meta := collections.CollectionMeta{
		Name:    reservedTypesCollection,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, _, err = mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	invalidateTypesCatalogCache()
	return mgr.OpenCollection(reservedTypesCollection)
}

func putTypesDoc(col *collections.Collection, id, payload []byte) error {
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace(id, payload)
		invalidateTypesCatalogCache()
		if err != nil {
			return err
		}
		if matched {
			return nil
		}
	}
	_, err = col.InsertBatch([][]byte{id}, [][]byte{payload})
	invalidateTypesCatalogCache()
	return err
}

func scanAllTypesDocs(col *collections.Collection) ([]collections.DocumentRecord, error) {
	var out []collections.DocumentRecord
	var afterID []byte
	for {
		var lastID []byte
		more, err := col.ScanDocumentsAfterFunc(afterID, 256, func(rec collections.DocumentRecord) (bool, error) {
			idCopy := append([]byte(nil), rec.ID...)
			out = append(out, collections.DocumentRecord{ID: idCopy, Document: append([]byte(nil), rec.Document...)})
			lastID = idCopy
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if !more || len(lastID) == 0 {
			break
		}
		afterID = lastID
	}
	return out, nil
}

func lookupUserType(mgr *collections.CollectionManager, rawName string) (*persistedUserType, bool, error) {
	name := normalizeUserTypeName(rawName)
	if mgr == nil || name == "" {
		return nil, false, nil
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, err := col.Get([]byte("type:" + name))
	if err != nil || len(raw) == 0 {
		return nil, false, err
	}
	var ut persistedUserType
	if err := json.Unmarshal(raw, &ut); err != nil {
		return nil, false, fmt.Errorf("treedb/sql: corrupt user type metadata for %q: %w", name, err)
	}
	if ut.Kind == UserTypeDomain {
		resolveDomainParentsInCollection(col, &ut, 0)
	}
	return &ut, true, nil
}

// ExecCreateType executes CREATE TYPE for ENUM and composite types.
func ExecCreateType(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTypeStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE TYPE statement", ErrSyntax)
	}
	name := normalizeUserTypeName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: type name cannot be empty", ErrSyntax)
	}
	if strings.HasPrefix(name, "pg_catalog.") {
		return typeErr(sqlStateReservedName, "permission denied to create %q", name)
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	docID := []byte("type:" + name)
	if existing, err := col.Get(docID); err != nil {
		return err
	} else if len(existing) > 0 {
		return typeErr(sqlStateDuplicateObject, "type %q already exists", name)
	}

	rec := persistedUserType{Name: name, Kind: stmt.Kind}
	switch stmt.Kind {
	case UserTypeEnum:
		seen := make(map[string]struct{}, len(stmt.EnumLabels))
		for _, lbl := range stmt.EnumLabels {
			if _, dup := seen[lbl]; dup {
				return typeErr(sqlStateDuplicateObject, "enum label %q used more than once", lbl)
			}
			seen[lbl] = struct{}{}
		}
		rec.EnumLabels = append([]string(nil), stmt.EnumLabels...)
	case UserTypeComposite:
		seen := make(map[string]struct{}, len(stmt.Fields))
		for _, f := range stmt.Fields {
			lower := strings.ToLower(f.Name)
			if _, dup := seen[lower]; dup {
				return typeErr(typeSQLStateDuplicateColumn, "column name %q specified more than once", f.Name)
			}
			seen[lower] = struct{}{}
			if _, err := mapSQLColumnType(ColumnDef{Name: f.Name, TypeName: f.TypeName, VectorDims: f.VectorDims}); err != nil {
				ftName := normalizeUserTypeName(f.TypeName)
				if rawFT, gErr := col.Get([]byte("type:" + ftName)); gErr != nil {
					return gErr
				} else if len(rawFT) == 0 {
					return typeErr(sqlStateUndefinedObject, "type %q does not exist", ftName)
				}
			}
		}
		rec.Fields = append([]CompositeFieldDef(nil), stmt.Fields...)
	default:
		return fmt.Errorf("%w: unsupported CREATE TYPE kind %q", ErrUnsupportedSQL, stmt.Kind)
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return putTypesDoc(col, docID, payload)
}

// ExecDropType executes DROP TYPE [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
func ExecDropType(ctx context.Context, mgr *collections.CollectionManager, stmt *DropTypeStmt) error {
	if stmt == nil || len(stmt.Names) == 0 {
		return fmt.Errorf("%w: nil or empty DROP TYPE statement", ErrSyntax)
	}
	return execDropUserTypes(ctx, mgr, stmt.Names, stmt.IfExists, stmt.Cascade, false)
}

func execDropUserTypes(ctx context.Context, mgr *collections.CollectionManager, names []string, ifExists, cascade, requireDomain bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if len(names) == 0 {
		return fmt.Errorf("%w: nil or empty DROP TYPE statement", ErrSyntax)
	}

	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	barrierLocked := true
	defer func() {
		if barrierLocked && unlockBarrier != nil {
			unlockBarrier()
		}
	}()

	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	locked := true
	defer func() {
		if locked && unlock != nil {
			unlock()
		}
	}()

	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if ifExists {
				return nil
			}
			return typeErr(sqlStateUndefinedObject, "type %q does not exist", normalizeUserTypeName(names[0]))
		}
		return err
	}

	dropSet := make(map[string]struct{}, len(names))
	var toDrop []string
	for _, rawName := range names {
		name := normalizeUserTypeName(rawName)
		if _, seen := dropSet[name]; seen {
			continue
		}
		raw, err := col.Get([]byte("type:" + name))
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			if ifExists {
				continue
			}
			return typeErr(sqlStateUndefinedObject, "type %q does not exist", name)
		}
		if requireDomain {
			var ut persistedUserType
			if json.Unmarshal(raw, &ut) == nil && ut.Kind != UserTypeDomain {
				return typeErr(typeSQLStateWrongObjectType, "%q is not a domain", name)
			}
		}
		dropSet[name] = struct{}{}
		toDrop = append(toDrop, name)
	}
	if len(toDrop) == 0 {
		return nil
	}

	docs, err := scanAllTypesDocs(col)
	if err != nil {
		return err
	}
	allTypes := make(map[string]*persistedUserType)
	var allBindings []*persistedTableTypeBindings
	var allDefaultDeps []*persistedTableDefaultTypeDeps
	for _, d := range docs {
		switch idStr := string(d.ID); {
		case strings.HasPrefix(idStr, "type:"):
			var ut persistedUserType
			if json.Unmarshal(d.Document, &ut) == nil {
				allTypes[ut.Name] = &ut
			}
		case strings.HasPrefix(idStr, "col:"):
			var b persistedTableTypeBindings
			if json.Unmarshal(d.Document, &b) == nil {
				allBindings = append(allBindings, &b)
			}
		case strings.HasPrefix(idStr, typeDefaultDepsPrefix):
			var dd persistedTableDefaultTypeDeps
			if json.Unmarshal(d.Document, &dd) == nil {
				allDefaultDeps = append(allDefaultDeps, &dd)
			}
		}
	}

	// Enforce RESTRICT or transitively expand CASCADE across dependent composite types and domains.
	for added := true; added; {
		added = false
		for tName, ut := range allTypes {
			if _, dropping := dropSet[tName]; dropping {
				continue
			}
			switch ut.Kind {
			case UserTypeComposite:
				for _, f := range ut.Fields {
					if dep := normalizeUserTypeName(f.TypeName); func() bool { _, ok := dropSet[dep]; return ok }() {
						if !cascade {
							return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", dep)
						}
						dropSet[tName] = struct{}{}
						toDrop = append(toDrop, tName)
						added = true
						break
					}
				}
			case UserTypeDomain:
				if dep := normalizeUserTypeName(ut.BaseType); func() bool { _, ok := dropSet[dep]; return ok }() {
					if !cascade {
						return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", dep)
					}
					dropSet[tName] = struct{}{}
					toDrop = append(toDrop, tName)
					added = true
				}
			}
		}
	}

	var deleteBindingTables []string
	var deleteDefaultDepTables []string
	tableColsToDrop := make(map[string][]string)
	tableDefaultsToDrop := make(map[string][]string)
	for _, b := range allBindings {
		exists, tErr := tableExists(mgr, b.Table)
		if tErr != nil {
			return tErr
		}
		if !exists {
			deleteBindingTables = append(deleteBindingTables, b.Table)
			continue
		}
		for colName, typeName := range b.Columns {
			if _, dropping := dropSet[typeName]; dropping {
				if !cascade {
					return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", typeName)
				}
				tableColsToDrop[b.Table] = append(tableColsToDrop[b.Table], colName)
			}
		}
	}
	for _, dd := range allDefaultDeps {
		exists, tErr := tableExists(mgr, dd.Table)
		if tErr != nil {
			return tErr
		}
		if !exists {
			deleteDefaultDepTables = append(deleteDefaultDepTables, dd.Table)
			continue
		}
		for colName, typeNames := range dd.Columns {
			for _, typeName := range typeNames {
				if _, dropping := dropSet[typeName]; dropping {
					if !cascade {
						return typeErr(typeSQLStateDependentObjects, "cannot drop type %s because other objects depend on it", typeName)
					}
					tableDefaultsToDrop[dd.Table] = append(tableDefaultsToDrop[dd.Table], colName)
					break
				}
			}
		}
	}

	if len(tableColsToDrop) > 0 || len(tableDefaultsToDrop) > 0 {
		// Release the types catalog and DDL barrier locks before invoking
		// ALTER TABLE (which acquires txDDLBarrierLockKey itself).
		locked = false
		unlock()
		barrierLocked = false
		unlockBarrier()
		alterTables := make(map[string]struct{}, len(tableColsToDrop)+len(tableDefaultsToDrop))
		for tbl := range tableColsToDrop {
			alterTables[tbl] = struct{}{}
		}
		for tbl := range tableDefaultsToDrop {
			alterTables[tbl] = struct{}{}
		}
		for tbl := range alterTables {
			droppingCol := make(map[string]bool, len(tableColsToDrop[tbl]))
			var actions []AlterTableAction
			for _, colName := range tableColsToDrop[tbl] {
				if droppingCol[colName] {
					continue
				}
				droppingCol[colName] = true
				actions = append(actions, AlterTableAction{
					Kind:     AlterActionDropColumn,
					Column:   colName,
					IfExists: true,
					Cascade:  true,
				})
			}
			seenDefaultCol := make(map[string]bool, len(tableDefaultsToDrop[tbl]))
			for _, colName := range tableDefaultsToDrop[tbl] {
				if droppingCol[colName] || seenDefaultCol[colName] {
					continue
				}
				seenDefaultCol[colName] = true
				actions = append(actions, AlterTableAction{
					Kind:   AlterActionDropDefault,
					Column: colName,
				})
			}
			if len(actions) == 0 {
				continue
			}
			if err := ExecAlterTable(ctx, mgr, &AlterTableStmt{Table: tbl, Actions: actions}); err != nil {
				return err
			}
		}
		var bErr, lErr error
		unlockBarrier, bErr = acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
		if bErr != nil {
			return bErr
		}
		barrierLocked = true
		unlock, lErr = acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
		if lErr != nil {
			return lErr
		}
		locked = true
		col, err = mgr.OpenCollection(reservedTypesCollection)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return nil
			}
			return err
		}
	}

	mutated := false
	defer func() {
		if mutated {
			invalidateTypesCatalogCache()
		}
	}()
	for _, tbl := range deleteBindingTables {
		mutated = true
		if err := col.Delete([]byte("col:" + tbl)); err != nil {
			return err
		}
	}
	for _, tbl := range deleteDefaultDepTables {
		mutated = true
		if err := col.Delete([]byte(typeDefaultDepsPrefix + tbl)); err != nil {
			return err
		}
	}
	for _, name := range toDrop {
		mutated = true
		if err := col.Delete([]byte("type:" + name)); err != nil {
			return err
		}
	}
	return nil
}

// resolveSQLColumnTypeWithMgr resolves built-in SQL column types first and
// falls back to registered user-defined ENUM/composite/domain types in
// _treedb_sql_types in a single lookup so callers derive storage mapping,
// backfill semantics, and column bindings from one consistent definition.
func resolveSQLColumnTypeWithMgr(mgr *collections.CollectionManager, col ColumnDef) (mappedSQLColumnType, *persistedUserType, bool, error) {
	mc, err := mapSQLColumnType(col)
	if err == nil || mgr == nil {
		return mc, nil, false, err
	}
	ut, ok, lErr := lookupUserType(mgr, col.TypeName)
	if lErr != nil {
		return mappedSQLColumnType{}, nil, false, lErr
	}
	if ok && (ut.Kind == UserTypeEnum || ut.Kind == UserTypeComposite) {
		mapped, mErr := mapSQLColumnType(ColumnDef{TypeName: "TEXT"})
		return mapped, ut, true, mErr
	}
	if ok && ut.Kind == UserTypeDomain {
		st := ut.StorageType
		if st == "" {
			st = ut.BaseType
		}
		mapped, mErr := mapSQLColumnType(ColumnDef{TypeName: st, VectorDims: ut.BaseVectorDims})
		return mapped, ut, true, mErr
	}
	return mappedSQLColumnType{}, nil, false, err
}

// mapSQLColumnTypeWithMgr resolves built-in SQL column types first and falls
// back to registered user-defined ENUM/composite types in _treedb_sql_types.
func mapSQLColumnTypeWithMgr(mgr *collections.CollectionManager, col ColumnDef) (mappedSQLColumnType, error) {
	mc, _, _, err := resolveSQLColumnTypeWithMgr(mgr, col)
	return mc, err
}

func recordCreateTableUserTypes(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) error {
	bindings, err := collectCreateTableUserTypes(ctx, mgr, stmt)
	if err != nil || len(bindings) == 0 {
		return err
	}
	return persistTableColumnBindingsMap(ctx, mgr, stmt.Name, bindings)
}

func collectCreateTableUserTypes(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) (map[string]string, error) {
	if mgr == nil || stmt == nil {
		return nil, nil
	}
	var bindings map[string]string
	if stmt.PartitionOf != nil {
		parentBindings, err := loadTableColumnBindingsCtx(ctx, mgr, stmt.PartitionOf.Parent)
		if err != nil {
			return nil, err
		}
		for colName, typeName := range parentBindings {
			if bindings == nil {
				bindings = make(map[string]string)
			}
			bindings[colName] = typeName
		}
	}
	for _, lc := range stmt.Likes {
		srcBindings, err := loadTableColumnBindingsCtx(ctx, mgr, lc.SourceTable)
		if err != nil {
			return nil, err
		}
		for colName, typeName := range srcBindings {
			if bindings == nil {
				bindings = make(map[string]string)
			}
			bindings[colName] = typeName
		}
	}
	explicit, err := collectColumnUserTypes(mgr, stmt.Columns)
	if err != nil {
		return nil, err
	}
	for colName, typeName := range explicit {
		if bindings == nil {
			bindings = make(map[string]string)
		}
		bindings[colName] = typeName
	}
	return bindings, nil
}

func validateReferencedUserTypesExist(mgr *collections.CollectionManager, typeBindings map[string]map[string]string, droppedSet map[string]bool) error {
	if mgr == nil || len(typeBindings) == 0 {
		return nil
	}
	checked := make(map[string]bool)
	for tbl, cols := range typeBindings {
		if droppedSet[tbl] || len(cols) == 0 {
			continue
		}
		for _, typeName := range cols {
			if checked[typeName] {
				continue
			}
			_, ok, err := lookupUserType(mgr, typeName)
			if err != nil {
				return err
			}
			if !ok {
				return typeErr(sqlStateUndefinedObject, "type %q does not exist", typeName)
			}
			checked[typeName] = true
		}
	}
	return nil
}

func userTypeDefinitionFingerprint(ut *persistedUserType) ([]byte, error) {
	if ut == nil {
		return nil, nil
	}
	var chain []persistedUserType
	seen := make(map[string]struct{}, 4)
	for cur := ut; cur != nil; cur = cur.resolvedParent {
		if _, dup := seen[cur.Name]; dup {
			break
		}
		seen[cur.Name] = struct{}{}
		copyUT := *cur
		copyUT.resolvedParent = nil
		chain = append(chain, copyUT)
	}
	return json.Marshal(chain)
}

func cloneTxTypeSnapshots(src map[string]map[string][]byte) map[string]map[string][]byte {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string][]byte, len(src))
	for tbl, cols := range src {
		if cols == nil {
			dst[tbl] = nil
			continue
		}
		cp := make(map[string][]byte, len(cols))
		for k, v := range cols {
			cp[k] = bytes.Clone(v)
		}
		dst[tbl] = cp
	}
	return dst
}

func validateReferencedUserTypeSnapshotsMatch(
	mgr *collections.CollectionManager,
	typeBindings map[string]map[string]string,
	typeSnapshots map[string]map[string][]byte,
	droppedSet map[string]bool,
) error {
	if mgr == nil || len(typeSnapshots) == 0 {
		return nil
	}
	liveCache := make(map[string][]byte)
	for tbl, colSnaps := range typeSnapshots {
		if droppedSet[tbl] || len(colSnaps) == 0 {
			continue
		}
		bindings := typeBindings[tbl]
		for colName, wantFP := range colSnaps {
			if len(wantFP) == 0 {
				continue
			}
			typeName := bindings[colName]
			if typeName == "" {
				continue
			}
			gotFP, cached := liveCache[typeName]
			if !cached {
				liveUT, ok, err := lookupUserType(mgr, typeName)
				if err != nil {
					return err
				}
				if !ok {
					return typeErr(sqlStateUndefinedObject, "type %q does not exist", typeName)
				}
				fp, fErr := userTypeDefinitionFingerprint(liveUT)
				if fErr != nil {
					return fErr
				}
				liveCache[typeName] = fp
				gotFP = fp
			}
			if !bytes.Equal(gotFP, wantFP) {
				return fmt.Errorf("%w: user type %q definition changed concurrently", collections.ErrTxnConflict, typeName)
			}
		}
	}
	return nil
}

func loadTableColumnBindingsCtx(ctx context.Context, mgr *collections.CollectionManager, tableName string) (map[string]string, error) {
	if mgr == nil || tableName == "" {
		return nil, nil
	}
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if raw, ok := lookup(typeTxColLookupPrefix + tableName); ok {
			if raw == "" {
				return nil, nil
			}
			var colMap map[string]string
			_ = json.Unmarshal([]byte(raw), &colMap)
			return colMap, nil
		}
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	raw, err := col.Get([]byte("col:" + tableName))
	if err != nil || len(raw) == 0 {
		return nil, err
	}
	var b persistedTableTypeBindings
	if json.Unmarshal(raw, &b) != nil || len(b.Columns) == 0 {
		return nil, nil
	}
	return b.Columns, nil
}

func recordTableColumnUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string, cols []ColumnDef) error {
	return persistTableColumnUserTypes(ctx, mgr, tableName, cols, false)
}

func addTableColumnUserType(ctx context.Context, mgr *collections.CollectionManager, tableName string, colDef ColumnDef) error {
	return persistTableColumnUserTypes(ctx, mgr, tableName, []ColumnDef{colDef}, true)
}

func persistTableColumnUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string, cols []ColumnDef, merge bool) error {
	if mgr == nil || len(cols) == 0 {
		return nil
	}
	bindings := make(map[string]string)
	for _, col := range cols {
		if _, err := mapSQLColumnType(col); err == nil {
			continue
		}
		ut, ok, err := lookupUserType(mgr, col.TypeName)
		if err != nil {
			return err
		}
		if ok {
			bindings[col.Name] = ut.Name
		}
	}
	if len(bindings) == 0 {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	id := []byte("col:" + tableName)
	rec := persistedTableTypeBindings{Table: tableName, Columns: bindings}
	if merge {
		if raw, err := col.Get(id); err != nil {
			return err
		} else if len(raw) > 0 {
			var existing persistedTableTypeBindings
			if json.Unmarshal(raw, &existing) == nil && existing.Columns != nil {
				for k, v := range bindings {
					existing.Columns[k] = v
				}
				rec.Columns = existing.Columns
			}
		}
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return putTypesDoc(col, id, payload)
}

func deleteTableColumnUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string) error {
	if mgr == nil || tableName == "" {
		return nil
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	defer invalidateTypesCatalogCache()
	if err := col.Delete([]byte("col:" + tableName)); err != nil {
		return err
	}
	return col.Delete([]byte(typeDefaultDepsPrefix + tableName))
}

func collectTableDefaultUserTypes(mgr *collections.CollectionManager, schema *collections.RowSchema) (map[string][]string, error) {
	if mgr == nil || schema == nil || len(schema.Columns) == 0 {
		return nil, nil
	}
	var deps map[string][]string
	for _, sc := range schema.Columns {
		if strings.TrimSpace(sc.DefaultExpr) == "" {
			continue
		}
		targets, err := collectDefaultCastTargetTypes(sc.DefaultExpr)
		if err != nil {
			return nil, err
		}
		var matched []string
		for _, target := range targets {
			ut, ok, lErr := lookupUserType(mgr, target)
			if lErr != nil {
				return nil, lErr
			}
			if ok {
				matched = append(matched, ut.Name)
			}
		}
		if len(matched) > 0 {
			if deps == nil {
				deps = make(map[string][]string)
			}
			deps[sc.Name] = matched
		}
	}
	return deps, nil
}

func validateSchemaDefaultUserTypesExist(mgr *collections.CollectionManager, schema *collections.RowSchema) error {
	if mgr == nil || schema == nil || len(schema.Columns) == 0 {
		return nil
	}
	checked := make(map[string]bool)
	for _, sc := range schema.Columns {
		if strings.TrimSpace(sc.DefaultExpr) == "" {
			continue
		}
		targets, err := collectDefaultCastTargetTypes(sc.DefaultExpr)
		if err != nil {
			return err
		}
		for _, target := range targets {
			if checked[target] {
				continue
			}
			_, ok, lErr := lookupUserType(mgr, target)
			if lErr != nil {
				return lErr
			}
			if !ok {
				return typeErr(sqlStateUndefinedObject, "type %q does not exist", target)
			}
			checked[target] = true
		}
	}
	return nil
}

func recordTableDefaultUserTypes(ctx context.Context, mgr *collections.CollectionManager, tableName string, schema *collections.RowSchema) error {
	if mgr == nil || tableName == "" {
		return nil
	}
	deps, err := collectTableDefaultUserTypes(mgr, schema)
	if err != nil {
		return err
	}
	if len(deps) == 0 {
		col, err := mgr.OpenCollection(reservedTypesCollection)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return nil
			}
			return err
		}
		unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
		if err != nil {
			return err
		}
		defer unlock()
		err = col.Delete([]byte(typeDefaultDepsPrefix + tableName))
		invalidateTypesCatalogCache()
		return err
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(persistedTableDefaultTypeDeps{Table: tableName, Columns: deps})
	if err != nil {
		return err
	}
	return putTypesDoc(col, []byte(typeDefaultDepsPrefix+tableName), payload)
}

func lookupUserTypeForColumnDef(mgr *collections.CollectionManager, col ColumnDef) (*persistedUserType, bool, error) {
	if _, err := mapSQLColumnType(col); err == nil {
		return nil, false, nil
	}
	return lookupUserType(mgr, col.TypeName)
}

func collectColumnUserTypes(mgr *collections.CollectionManager, cols []ColumnDef) (map[string]string, error) {
	if mgr == nil || len(cols) == 0 {
		return nil, nil
	}
	var bindings map[string]string
	for _, col := range cols {
		ut, ok, err := lookupUserTypeForColumnDef(mgr, col)
		if err != nil {
			return nil, err
		}
		if ok {
			if bindings == nil {
				bindings = make(map[string]string)
			}
			bindings[col.Name] = ut.Name
		}
	}
	return bindings, nil
}

func cloneTxTypeBindings(src map[string]map[string]string) map[string]map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string]string, len(src))
	for tbl, cols := range src {
		if cols == nil {
			dst[tbl] = nil
			continue
		}
		cp := make(map[string]string, len(cols))
		for k, v := range cols {
			cp[k] = v
		}
		dst[tbl] = cp
	}
	return dst
}

func persistTableColumnBindingsMap(ctx context.Context, mgr *collections.CollectionManager, tableName string, bindings map[string]string) error {
	if mgr == nil || tableName == "" {
		return nil
	}
	if len(bindings) == 0 {
		return deleteTableColumnUserTypes(ctx, mgr, tableName)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := openOrCreateTypesCollection(mgr)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(persistedTableTypeBindings{Table: tableName, Columns: bindings})
	if err != nil {
		return err
	}
	return putTypesDoc(col, []byte("col:"+tableName), payload)
}

func updateTableColumnUserTypesAfterAlter(ctx context.Context, mgr *collections.CollectionManager, tableName string, dropped []string, retyped map[string]string) error {
	if mgr == nil || tableName == "" || (len(dropped) == 0 && len(retyped) == 0) {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, reservedTypesCollection)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			hasNew := false
			for _, tn := range retyped {
				if tn != "" {
					hasNew = true
					break
				}
			}
			if !hasNew {
				return nil
			}
			col, err = openOrCreateTypesCollection(mgr)
		}
		if err != nil {
			return err
		}
	}
	id := []byte("col:" + tableName)
	b := persistedTableTypeBindings{Table: tableName, Columns: make(map[string]string)}
	if raw, err := col.Get(id); err != nil {
		return err
	} else if len(raw) > 0 {
		_ = json.Unmarshal(raw, &b)
		if b.Columns == nil {
			b.Columns = make(map[string]string)
		}
	}
	for _, colName := range dropped {
		delete(b.Columns, colName)
	}
	for colName, typeName := range retyped {
		if typeName == "" {
			delete(b.Columns, colName)
		} else {
			b.Columns[colName] = typeName
		}
	}
	if len(b.Columns) == 0 {
		err := col.Delete(id)
		invalidateTypesCatalogCache()
		return err
	}
	payload, err := json.Marshal(b)
	if err != nil {
		return err
	}
	return putTypesDoc(col, id, payload)
}

const (
	typesCacheMaxManagers = 1024
	typesCacheMaxTables   = 512
	typeTxColKeyMaxCached = 512
)

type typesCacheKey struct {
	dbWeak weak.Pointer[backenddb.DB]
	cmWeak weak.Pointer[collections.CollectionManager]
}

type typesManagerCacheEntry struct {
	mu                sync.Mutex
	epoch             atomic.Uint64
	noTypesCollection atomic.Bool
	tables            atomic.Pointer[map[string]map[string]*persistedUserType]
	cleanup           runtime.Cleanup // guarded by typesCacheMu
	hasCleanup        bool            // guarded by typesCacheMu
}

type typesCacheCleanupArg struct {
	key   typesCacheKey
	entry *typesManagerCacheEntry
}

var (
	// typesCatalogGlobalEpoch increments after every committed mutation to
	// reservedTypesCollection so per-manager caches refresh cleanly.
	typesCatalogGlobalEpoch atomic.Uint64

	typesCacheMu   sync.Mutex
	typesCacheMap  = make(map[typesCacheKey]*typesManagerCacheEntry)
	typesCacheSnap atomic.Pointer[map[typesCacheKey]*typesManagerCacheEntry]

	typeTxColKeyMu   sync.Mutex
	typeTxColKeyMap  = make(map[string]string)
	typeTxColKeySnap atomic.Pointer[map[string]string]
)

func invalidateTypesCatalogCache() {
	typesCatalogGlobalEpoch.Add(1)
}

func typeTxColLookupKey(tableName string) string {
	if snap := typeTxColKeySnap.Load(); snap != nil {
		if k, ok := (*snap)[tableName]; ok {
			return k
		}
	}
	k := typeTxColLookupPrefix + tableName
	typeTxColKeyMu.Lock()
	if existing, ok := typeTxColKeyMap[tableName]; ok {
		typeTxColKeyMu.Unlock()
		return existing
	}
	if len(typeTxColKeyMap) < typeTxColKeyMaxCached {
		typeTxColKeyMap[tableName] = k
		cp := make(map[string]string, len(typeTxColKeyMap))
		for tn, val := range typeTxColKeyMap {
			cp[tn] = val
		}
		typeTxColKeySnap.Store(&cp)
	}
	typeTxColKeyMu.Unlock()
	return k
}

func makeTypesCacheKey(mgr *collections.CollectionManager) (typesCacheKey, *backenddb.DB, *collections.CollectionManager, bool) {
	if mgr == nil {
		return typesCacheKey{}, nil, nil, false
	}
	switch v := mgr.BackendIdentity().(type) {
	case *backenddb.DB:
		if v == nil {
			return typesCacheKey{}, nil, nil, false
		}
		return typesCacheKey{dbWeak: weak.Make(v)}, v, nil, true
	case *collections.CollectionManager:
		if v == nil {
			return typesCacheKey{}, nil, nil, false
		}
		return typesCacheKey{cmWeak: weak.Make(v)}, nil, v, true
	default:
		return typesCacheKey{}, nil, nil, false
	}
}

func publishTypesCacheSnapLocked() {
	if len(typesCacheMap) == 0 {
		typesCacheSnap.Store(nil)
		return
	}
	cp := make(map[typesCacheKey]*typesManagerCacheEntry, len(typesCacheMap))
	for k, v := range typesCacheMap {
		cp[k] = v
	}
	typesCacheSnap.Store(&cp)
}

func stopTypesCacheEntryCleanupLocked(e *typesManagerCacheEntry) {
	if e != nil && e.hasCleanup {
		e.cleanup.Stop()
		e.cleanup = runtime.Cleanup{}
		e.hasCleanup = false
	}
}

func cleanupTypesCacheEntry(arg typesCacheCleanupArg) {
	typesCacheMu.Lock()
	if cur, exists := typesCacheMap[arg.key]; exists && cur == arg.entry {
		delete(typesCacheMap, arg.key)
		publishTypesCacheSnapLocked()
	}
	typesCacheMu.Unlock()
}

func getOrCreateTypesManagerCacheEntry(key typesCacheKey, db *backenddb.DB, cm *collections.CollectionManager) *typesManagerCacheEntry {
	if snap := typesCacheSnap.Load(); snap != nil {
		if entry := (*snap)[key]; entry != nil {
			return entry
		}
	}
	typesCacheMu.Lock()
	if entry := typesCacheMap[key]; entry != nil {
		typesCacheMu.Unlock()
		return entry
	}
	if len(typesCacheMap) >= typesCacheMaxManagers {
		for k, e := range typesCacheMap {
			if (k.dbWeak != weak.Pointer[backenddb.DB]{} && k.dbWeak.Value() == nil) ||
				(k.cmWeak != weak.Pointer[collections.CollectionManager]{} && k.cmWeak.Value() == nil) {
				stopTypesCacheEntryCleanupLocked(e)
				delete(typesCacheMap, k)
			}
		}
		if len(typesCacheMap) >= typesCacheMaxManagers {
			for k, e := range typesCacheMap {
				stopTypesCacheEntryCleanupLocked(e)
				delete(typesCacheMap, k)
			}
		}
	}
	entry := &typesManagerCacheEntry{}
	if db != nil {
		entry.cleanup = runtime.AddCleanup(db, cleanupTypesCacheEntry, typesCacheCleanupArg{key: key, entry: entry})
		entry.hasCleanup = true
	} else if cm != nil {
		entry.cleanup = runtime.AddCleanup(cm, cleanupTypesCacheEntry, typesCacheCleanupArg{key: key, entry: entry})
		entry.hasCleanup = true
	}
	typesCacheMap[key] = entry
	publishTypesCacheSnapLocked()
	typesCacheMu.Unlock()
	return entry
}

func loadTableEnumColumns(mgr *collections.CollectionManager, tableName string) (map[string]*persistedUserType, error) {
	return loadTableEnumColumnsCtx(context.Background(), mgr, tableName)
}

// loadTableEnumColumnsCtx returns the ENUM/DOMAIN user types bound to columns
// of tableName. The returned map and its *persistedUserType values are
// read-only and may be shared across concurrent callers; callers must not
// mutate them.
func loadTableEnumColumnsCtx(ctx context.Context, mgr *collections.CollectionManager, tableName string) (map[string]*persistedUserType, error) {
	if mgr == nil || tableName == "" {
		return nil, nil
	}
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if raw, ok := lookup(typeTxColLookupKey(tableName)); ok {
			return loadTableEnumColumnsTxOverride(mgr, tableName, raw)
		}
	}
	key, db, cm, keyOK := makeTypesCacheKey(mgr)
	if keyOK {
		curEpoch := typesCatalogGlobalEpoch.Load() + 1
		if snap := typesCacheSnap.Load(); snap != nil {
			if entry := (*snap)[key]; entry != nil && entry.epoch.Load() == curEpoch {
				if entry.noTypesCollection.Load() {
					return nil, nil
				}
				if tblSnap := entry.tables.Load(); tblSnap != nil {
					if cached, ok := (*tblSnap)[tableName]; ok {
						return cached, nil
					}
				}
			}
		}
		return loadTableEnumColumnsCacheMiss(mgr, tableName, key, db, cm)
	}
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return loadTableEnumColumnsFromCollection(col, tableName, nil)
}

func loadTableEnumColumnsTxOverride(mgr *collections.CollectionManager, tableName, raw string) (map[string]*persistedUserType, error) {
	if raw == "" {
		return nil, nil
	}
	var colMap map[string]string
	_ = json.Unmarshal([]byte(raw), &colMap)
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return loadTableEnumColumnsFromCollection(col, tableName, colMap)
}

func loadTableEnumColumnsCacheMiss(
	mgr *collections.CollectionManager,
	tableName string,
	key typesCacheKey,
	db *backenddb.DB,
	cm *collections.CollectionManager,
) (map[string]*persistedUserType, error) {
	entry := getOrCreateTypesManagerCacheEntry(key, db, cm)
	readEpoch := typesCatalogGlobalEpoch.Load() + 1
	col, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			entry.mu.Lock()
			if typesCatalogGlobalEpoch.Load()+1 == readEpoch {
				entry.tables.Store(nil)
				entry.noTypesCollection.Store(true)
				entry.epoch.Store(readEpoch)
			}
			entry.mu.Unlock()
			return nil, nil
		}
		return nil, err
	}
	out, err := loadTableEnumColumnsFromCollection(col, tableName, nil)
	if err != nil {
		return nil, err
	}
	entry.mu.Lock()
	if typesCatalogGlobalEpoch.Load()+1 == readEpoch {
		var nextTbls map[string]map[string]*persistedUserType
		if entry.epoch.Load() == readEpoch {
			if prev := entry.tables.Load(); prev != nil {
				if _, exists := (*prev)[tableName]; !exists && len(*prev) >= typesCacheMaxTables {
					// Preserve the warm 512-table snapshot instead of discarding
					// all cached entries on an overflow miss in the same epoch.
					entry.mu.Unlock()
					return out, nil
				}
				nextTbls = make(map[string]map[string]*persistedUserType, len(*prev)+1)
				for k, v := range *prev {
					nextTbls[k] = v
				}
			}
		}
		if nextTbls == nil {
			nextTbls = make(map[string]map[string]*persistedUserType, 4)
		}
		nextTbls[tableName] = out
		entry.tables.Store(&nextTbls)
		entry.noTypesCollection.Store(false)
		entry.epoch.Store(readEpoch)
	}
	entry.mu.Unlock()
	return out, nil
}

func loadTableEnumColumnsFromCollection(col *collections.Collection, tableName string, colMap map[string]string) (map[string]*persistedUserType, error) {
	if colMap == nil {
		raw, err := col.Get([]byte("col:" + tableName))
		if err != nil || len(raw) == 0 {
			return nil, err
		}
		var b persistedTableTypeBindings
		if json.Unmarshal(raw, &b) != nil || len(b.Columns) == 0 {
			return nil, nil
		}
		colMap = b.Columns
	}
	var out map[string]*persistedUserType
	for colName, typeName := range colMap {
		tRaw, err := col.Get([]byte("type:" + typeName))
		if err != nil {
			return nil, err
		}
		if len(tRaw) == 0 {
			continue
		}
		var ut persistedUserType
		if err := json.Unmarshal(tRaw, &ut); err != nil {
			return nil, err
		}
		if ut.Kind == UserTypeEnum || ut.Kind == UserTypeDomain {
			if ut.Kind == UserTypeDomain {
				resolveDomainParentsInCollection(col, &ut, 0)
			}
			if out == nil {
				out = make(map[string]*persistedUserType)
			}
			out[colName] = &ut
		}
	}
	return out, nil
}

// withTypeSession attaches a user-type lookup hook to ctx's session param lookup.
func (c *sqlConn) withTypeSession(ctx context.Context) context.Context {
	mgr := c.connector.mgr
	prev := SessionParamLookupFromContext(ctx)
	return WithSessionParamLookup(ctx, func(key string) (string, bool) {
		if strings.HasPrefix(key, typeLookupPrefix) {
			ut, ok, err := lookupUserType(mgr, key[len(typeLookupPrefix):])
			if err != nil || !ok {
				return "", false
			}
			b, err := json.Marshal(ut)
			if err != nil {
				return "", false
			}
			return string(b), true
		}
		if strings.HasPrefix(key, typeTxColLookupPrefix) && c.activeTx != nil && c.txTypeBindings != nil {
			tbl := key[len(typeTxColLookupPrefix):]
			if cols, ok := c.txTypeBindings[tbl]; ok {
				if len(cols) == 0 {
					return "", true
				}
				b, err := json.Marshal(cols)
				if err != nil {
					return "", false
				}
				return string(b), true
			}
		}
		if prev != nil {
			return prev(key)
		}
		return "", false
	})
}

func lookupUserTypeFromSession(sessionLookup func(string) (string, bool), rawName string) (*persistedUserType, bool) {
	name := normalizeUserTypeName(rawName)
	if sessionLookup == nil || name == "" {
		return nil, false
	}
	raw, ok := sessionLookup(typeLookupPrefix + name)
	if !ok || raw == "" {
		return nil, false
	}
	var ut persistedUserType
	if json.Unmarshal([]byte(raw), &ut) != nil {
		return nil, false
	}
	return &ut, true
}

func formatValueForEnumError(v query.Value) string {
	switch v.Kind {
	case query.KindString:
		return v.AsString()
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10)
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10)
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64)
	case query.KindBool:
		return strconv.FormatBool(v.Bool)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func enumHasLabel(ut *persistedUserType, val string) bool {
	for _, lbl := range ut.EnumLabels {
		if lbl == val {
			return true
		}
	}
	return false
}

func evalUserTypeCastValue(v query.Value, ut *persistedUserType) (query.Value, error) {
	return evalUserTypeCastValueContext(context.Background(), v, ut)
}

func evalUserTypeCastValueContext(ctx context.Context, v query.Value, ut *persistedUserType) (query.Value, error) {
	return evalUserTypeCastValueRecContext(ctx, v, ut, nil, 0)
}

func validateRowValueForEnum(ut *persistedUserType, rv collections.RowValue) error {
	return validateRowValueForEnumContext(context.Background(), ut, rv)
}

func validateRowValueForEnumContext(ctx context.Context, ut *persistedUserType, rv collections.RowValue) error {
	if ut == nil {
		return nil
	}
	if ut.Kind == UserTypeDomain {
		return validateRowValueForDomainContext(ctx, ut, rv)
	}
	if ut.Kind != UserTypeEnum || rv.IsNull || enumHasLabel(ut, rv.String) {
		return nil
	}
	return typeErr(typeSQLStateInvalidTextRepresentation, "invalid input value for enum %s: %q", ut.Name, rv.String)
}

func hasCheckableEnumUpdateOp(ops []compiledUpdateOp) bool {
	for i := range ops {
		if ops[i].Kind != updateOpInc && ops[i].DefaultCol == nil {
			return true
		}
	}
	return false
}

func validateUpdateOpsWithEnumCols(ctx context.Context, enumCols map[string]*persistedUserType, ops []compiledUpdateOp) error {
	for i := range ops {
		if ops[i].Kind == updateOpInc || ops[i].DefaultCol != nil {
			continue
		}
		if ut, ok := enumCols[ops[i].Path]; ok {
			coerced, err := evalUserTypeCastValueContext(ctx, ops[i].Val, ut)
			if err != nil {
				return err
			}
			ops[i].Val = coerced
		}
	}
	return nil
}

func validateUpdateOpsEnumColumns(ctx context.Context, mgr *collections.CollectionManager, table string, ops []compiledUpdateOp) error {
	if mgr == nil || table == "" || len(ops) == 0 || !hasCheckableEnumUpdateOp(ops) {
		return nil
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, table)
	if err != nil || len(enumCols) == 0 {
		return err
	}
	return validateUpdateOpsWithEnumCols(ctx, enumCols, ops)
}

// validatePerRowUpdateOpsEnumColumns loads table enum/domain column metadata
// once for a multi-row UPDATE statement and validates every row's compiled ops
// identically to validateUpdateOpsEnumColumns.
func validatePerRowUpdateOpsEnumColumns(ctx context.Context, mgr *collections.CollectionManager, table string, perRowOps [][]compiledUpdateOp) error {
	if mgr == nil || table == "" || len(perRowOps) == 0 {
		return nil
	}
	hasCheckable := false
	for _, ops := range perRowOps {
		if hasCheckableEnumUpdateOp(ops) {
			hasCheckable = true
			break
		}
	}
	if !hasCheckable {
		return nil
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, table)
	if err != nil || len(enumCols) == 0 {
		return err
	}
	for _, ops := range perRowOps {
		if len(ops) == 0 {
			continue
		}
		if err := validateUpdateOpsWithEnumCols(ctx, enumCols, ops); err != nil {
			return err
		}
	}
	return nil
}

func evalSQLCastExprValueWithLookup(innerAST Expr, v query.Value, targetType string, sessionLookup func(string) (string, bool)) (query.Value, error) {
	return evalSQLCastExprValueWithLookupContext(context.Background(), innerAST, v, targetType, sessionLookup)
}

func evalSQLCastExprValueWithLookupContext(ctx context.Context, innerAST Expr, v query.Value, targetType string, sessionLookup func(string) (string, bool)) (query.Value, error) {
	res, err := evalSQLCastExprValue(innerAST, v, targetType)
	if err == nil {
		return res, nil
	}
	if ut, ok := lookupUserTypeFromSession(sessionLookup, targetType); ok {
		return evalUserTypeCastValueRecContext(ctx, v, ut, func(name string) (*persistedUserType, bool) {
			return lookupUserTypeFromSession(sessionLookup, name)
		}, 0)
	}
	return query.Value{}, err
}

func evalSQLCastExprValueWithMgr(innerAST Expr, v query.Value, targetType string, mgr *collections.CollectionManager) (query.Value, error) {
	return evalSQLCastExprValueWithMgrContext(context.Background(), innerAST, v, targetType, mgr)
}

func evalSQLCastExprValueWithMgrContext(ctx context.Context, innerAST Expr, v query.Value, targetType string, mgr *collections.CollectionManager) (query.Value, error) {
	res, err := evalSQLCastExprValue(innerAST, v, targetType)
	if err == nil {
		return res, nil
	}
	if ut, ok, lErr := lookupUserType(mgr, targetType); lErr != nil {
		return query.Value{}, lErr
	} else if ok {
		return evalUserTypeCastValueRecContext(ctx, v, ut, nil, 0)
	}
	return query.Value{}, err
}

func lowerSQLCastExprWithLookup(innerAST Expr, inner *query.Expr, targetType string, sessionLookup func(string) (string, bool)) (*query.Expr, error) {
	return lowerSQLCastExprWithLookupContext(context.Background(), innerAST, inner, targetType, sessionLookup)
}

func lowerSQLCastExprWithLookupContext(ctx context.Context, innerAST Expr, inner *query.Expr, targetType string, sessionLookup func(string) (string, bool)) (*query.Expr, error) {
	expr, err := lowerSQLCastExpr(innerAST, inner, targetType)
	if err == nil {
		return expr, nil
	}
	if ut, ok := lookupUserTypeFromSession(sessionLookup, targetType); ok {
		parentLookup := func(name string) (*persistedUserType, bool) {
			return lookupUserTypeFromSession(sessionLookup, name)
		}
		if inner != nil && inner.Kind == query.ExprLiteral {
			v, err := evalUserTypeCastValueRecContext(ctx, inner.Lit, ut, parentLookup, 0)
			if err != nil {
				return nil, err
			}
			return query.Lit(v), nil
		}
		utCopy := *ut
		return query.CallCustom("CAST_USER_TYPE", func(args []query.Value) (query.Value, error) {
			if len(args) != 1 {
				return query.NullValue(), nil
			}
			return evalUserTypeCastValueRecContext(ctx, args[0], &utCopy, parentLookup, 0)
		}, inner), nil
	}
	return nil, err
}
