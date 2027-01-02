package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// ParamValue holds a bound SQL parameter value. When IsVec is true, Vec holds
// a float32 vector directly without string conversion.
type ParamValue struct {
	Val   query.Value
	Vec   []float32
	IsVec bool
}

// joinFieldExtract records a post-extraction from a Lookup join object slot.
type joinFieldExtract struct {
	OutColIdx    int
	SourceColIdx int
	Field        string // empty means whole object
}

// CompiledSelect pairs a compiled TreeDB/query physical plan with SQL-level
// output metadata (EXPLAIN mode, column names, join field extraction, star format).
type CompiledSelect struct {
	Plan            *query.CompiledPlan
	Explain         bool
	LimitZero       bool
	PostDistinct    bool
	PostLimit       int
	PostOffset      int
	Columns         []string
	JoinExtracts    []joinFieldExtract
	AsTextCols      []bool
	AsPGArrayCols   []bool
	AsJSONBCols     []bool
	DecodedJSONCols []bool
	DocBackedCols   []bool
	DocColIdx       int // >= 0 if SELECT * projects _doc that may need JSON materialization
	DocFormat       collections.DocumentFormat
	Collection      *collections.Collection
}

// CompileSelect lowers a parsed SelectStmt onto a TreeDB/query CompiledPlan
// with NullSemanticsSQL.
type databaseNameCtxKey struct{}

// WithDatabaseName attaches the active connection database name to ctx so
// scalar functions such as current_database() reflect the session database.
func WithDatabaseName(ctx context.Context, name string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if name == "" {
		return ctx
	}
	return context.WithValue(ctx, databaseNameCtxKey{}, name)
}

// DatabaseNameFromContext returns the active database name attached to ctx, or
// "postgres" when none is set.
func DatabaseNameFromContext(ctx context.Context) string {
	if ctx != nil {
		if name, ok := ctx.Value(databaseNameCtxKey{}).(string); ok && name != "" {
			return name
		}
	}
	return "postgres"
}

func CompileSelect(
	col *collections.Collection,
	resolver query.CollectionResolver,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
) (*CompiledSelect, error) {
	return compileSelectWithDatabase(col, resolver, stmt, params, opts, "postgres")
}

func compileSelectWithDatabase(
	col *collections.Collection,
	resolver query.CollectionResolver,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	databaseName string,
) (*CompiledSelect, error) {
	return compileSelectWithContext(context.Background(), col, resolver, stmt, params, opts, databaseName)
}

func compileSelectWithContext(
	ctx context.Context,
	col *collections.Collection,
	resolver query.CollectionResolver,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	databaseName string,
) (*CompiledSelect, error) {
	if col == nil {
		return nil, fmt.Errorf("%w: nil collection", ErrSyntax)
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil select statement", ErrSyntax)
	}
	if stmt.HasExtended || len(stmt.With) > 0 || stmt.From.Subquery != nil || stmt.From.Name == "" || (stmt.Join != nil && (stmt.Join.IsRight || stmt.Join.IsFull)) {
		return nil, fmt.Errorf("%w: extended SELECT features (CTEs, subqueries, windows, RIGHT/FULL JOIN, literal SELECT) require execution via database/sql rather than CompileSelect", ErrUnsupportedSQL)
	}

	opts.NullSemantics = query.NullSemanticsSQL
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	opts.Params = qParams

	var meta collections.CollectionMeta
	if mp := col.CachedMeta(); mp != nil {
		meta = *mp
	}
	c := &selectCompiler{
		col:           col,
		catalogCtx:    ctx,
		databaseName:  databaseName,
		sessionLookup: SessionParamLookupFromContext(ctx),
		meta:          meta,
		stmt:          stmt,
		params:        params,
		primaryTable:  stmt.From.Name,
		primaryAlias:  stmt.From.Alias,
		aggIndex:      make(map[string]string),
		docColIdx:     -1,
	}
	if stmt.Unnest != nil {
		c.unnestAlias = stmt.Unnest.Alias
	}
	if stmt.Join != nil {
		c.joinTable = stmt.Join.Table
		c.joinAlias = stmt.Join.Alias
		if resolver != nil && stmt.Join.Table != "" {
			if jcol, jerr := resolver.OpenCollection(stmt.Join.Table); jerr == nil && jcol != nil {
				if jmeta := jcol.CachedMeta(); jmeta != nil {
					c.joinMeta = *jmeta
					c.joinSchema = jmeta.Options.RowSchema
				}
				c.joinDocFormat = jcol.StorageLayoutSummary().DocumentFormat
			}
		}
	}
	if stmt.Unnest != nil && (stmt.Unnest.Path != "" || (stmt.Unnest.PathIdent != nil && len(stmt.Unnest.PathIdent.Parts) > 0)) {
		isJoin, fieldParts, _ := c.resolveUnnestBinding()
		var decodeTarget string
		if len(fieldParts) == 1 {
			fieldName := fieldParts[0]
			if isJoin {
				if t, ok := rowSchemaArrayReadDecodeTarget(c.joinSchema, fieldName); ok {
					decodeTarget = strings.TrimSuffix(t, "[]")
				}
			} else if t, ok := rowSchemaArrayReadDecodeTarget(c.meta.Options.RowSchema, fieldName); ok {
				decodeTarget = strings.TrimSuffix(t, "[]")
			}
		}
		c.unnestDecodeTarget = decodeTarget
	}

	if qt, err := collectSelectQuantifiedParamTargets(stmt, c.exprTypeScope()); err != nil {
		return nil, err
	} else if len(qt) > 0 {
		c.quantifiedTargets = qt
	}

	plan, err := c.buildPlan()
	if err != nil {
		return nil, err
	}
	rewritePlanPrimaryKeyPredicates(&plan, c.meta, qParams)

	cp, err := query.Compile(col, resolver, plan, opts)
	if err != nil {
		return nil, err
	}
	if (plan.TextSearch != nil || plan.HybridSearch != nil) && plan.Filter != nil {
		return nil, fmt.Errorf("%w: scalar WHERE predicates cannot be combined with TopK MATCH/hybrid text search", ErrUnsupportedSQL)
	}
	if plan.VectorSearch != nil && plan.Filter != nil {
		exp := cp.Explain()
		if len(exp.PushedPredicates) == 0 || !filterFullyPushed(plan.Filter, exp.PushedPredicates) {
			return nil, fmt.Errorf("%w: unindexed or residual scalar WHERE predicate cannot be combined with TopK VECTOR_DISTANCE search", ErrUnsupportedSQL)
		}
	}

	docFmt := col.StorageLayoutSummary().DocumentFormat
	if docFmt == collections.DocumentFormatDefault {
		docFmt = collections.DocumentFormatJSON
	}

	if len(c.outColumns) > 0 && len(c.docBackedCols) < len(c.outColumns) {
		grown := make([]bool, len(c.outColumns))
		copy(grown, c.docBackedCols)
		c.docBackedCols = grown
	}

	return &CompiledSelect{
		Plan:            cp,
		Explain:         stmt.Explain,
		LimitZero:       c.limitZero,
		PostDistinct:    c.postDistinct,
		PostLimit:       c.postLimit,
		PostOffset:      c.postOffset,
		Columns:         c.outColumns,
		JoinExtracts:    c.joinExtracts,
		AsTextCols:      c.asTextCols,
		AsPGArrayCols:   c.asPGArrayCols,
		AsJSONBCols:     c.asJSONBCols,
		DecodedJSONCols: c.decodedJSONCols,
		DocBackedCols:   c.docBackedCols,
		DocColIdx:       c.docColIdx,
		DocFormat:       docFmt,
		Collection:      col,
	}, nil
}

type selectCompiler struct {
	catalogCtx         context.Context
	col                *collections.Collection
	databaseName       string
	sessionLookup      func(string) (string, bool)
	meta               collections.CollectionMeta
	stmt               *SelectStmt
	params             []ParamValue
	primaryTable       string
	primaryAlias       string
	unnestAlias        string
	unnestDecodeTarget string
	joinTable          string
	joinAlias          string
	joinMeta           collections.CollectionMeta
	joinSchema         *collections.RowSchema
	joinDocFormat      collections.DocumentFormat
	quantifiedTargets  map[int]string

	textSearch            *query.TextSearchSpec
	vectorSearch          *query.VectorSearchSpec
	vectorMetric          string
	vectorDistanceExposed bool
	inBareOrderBy         bool

	hasAgg   bool
	aggs     []query.AggSpec
	aggIndex map[string]string // canonical key -> synthetic agg column name

	limitZero                   bool
	postDistinct                bool
	postLimit                   int
	postOffset                  int
	joinNeedsFullObj            bool
	joinNeedsRawDoc             bool
	joinRawDocFull              bool
	joinRawDocFields            []string
	joinRawDocFieldsSeen        map[string]struct{}
	joinGroupNeedsRawDoc        bool
	joinRawDocName              string
	joinNeedsRawBSONDoc         bool
	joinGroupNeedsRawBSONDoc    bool
	joinRawBSONDocName          string
	primaryGroupNeedsRawBSONDoc bool
	joinFieldsNeeded            []string
	joinFieldsSeen              map[string]struct{}
	joinExtracts                []joinFieldExtract
	asTextCols                  []bool
	asPGArrayCols               []bool
	asJSONBCols                 []bool
	decodedJSONCols             []bool
	docBackedCols               []bool
	outColumns                  []string
	outColExprs                 []*query.Expr
	outColIsVecDist             []bool
	aliasIsVecDist              map[string]bool
	docColIdx                   int
	aliasToExpr                 map[string]*query.Expr
	ambiguousSelectAlias        map[string]bool
}

func (c *selectCompiler) buildPlan() (query.QueryPlan, error) {
	plan := query.QueryPlan{
		CollectionName: c.stmt.From.Name,
		Distinct:       c.stmt.Distinct,
	}

	// LIMIT and OFFSET.
	if c.stmt.Limit != nil {
		n, err := c.evalIntParam(c.stmt.Limit, "LIMIT")
		if err != nil {
			return plan, err
		}
		if n == 0 {
			c.limitZero = true
		}
		plan.Limit = n
	}
	if c.stmt.Offset != nil {
		n, err := c.evalIntParam(c.stmt.Offset, "OFFSET")
		if err != nil {
			return plan, err
		}
		plan.Offset = n
	}

	// UNNEST.
	if c.stmt.Unnest != nil {
		isJoin, parts, hasExplicitParts := c.resolveUnnestBinding()
		if isJoin {
			targetName := c.stmt.Unnest.Path
			if c.stmt.Unnest.PathIdent != nil {
				targetName = c.stmt.Unnest.PathIdent.Path()
			}
			return plan, fmt.Errorf("%w: UNNEST on joined table %q is not supported", ErrUnsupportedSQL, targetName)
		}
		if hasExplicitParts {
			plan.Unnest = &query.UnnestSpec{
				Path:      strings.Join(parts, "."),
				PathParts: parts,
				Alias:     c.stmt.Unnest.Alias,
			}
		} else {
			plan.Unnest = &query.UnnestSpec{
				Path:  c.stripPrimaryPrefix(c.stmt.Unnest.Path),
				Alias: c.stmt.Unnest.Alias,
			}
		}
	}

	// JOIN -> Lookup.
	if c.stmt.Join != nil {
		j := c.stmt.Join
		if j.OnExpr != nil {
			return plan, fmt.Errorf("%w: general JOIN ON conditions require execution via database/sql rather than CompileSelect", ErrUnsupportedSQL)
		}
		leftID, rightID := j.equalityKeys()
		localField, foreignField, err := c.resolveJoinOnIdents(leftID, rightID)
		if err != nil {
			return plan, err
		}
		plan.Lookup = &query.LookupSpec{
			ForeignCollection: j.Table,
			LocalField:        localField,
			ForeignField:      foreignField,
			As:                j.Alias,
			JoinKind:          j.Kind,
		}
	}

	// Detect whether this is an aggregate query.
	c.hasAgg = len(c.stmt.GroupBy) > 0 || c.stmt.Having != nil
	if !c.hasAgg {
		for _, item := range c.stmt.Select {
			if !item.Star && containsAggregate(item.Expr) {
				c.hasAgg = true
				break
			}
		}
	}
	if !c.hasAgg {
		for _, ob := range c.stmt.OrderBy {
			if containsAggregate(ob.Expr) {
				c.hasAgg = true
				break
			}
		}
	}

	// Scan for MATCH / VECTOR_DISTANCE in WHERE, SELECT, ORDER BY.
	if c.stmt.Where != nil {
		if c.stmt.Join != nil && c.exprReferencesForeign(c.stmt.Where) {
			return plan, fmt.Errorf("%w: WHERE predicates referencing joined table %q are not supported", ErrUnsupportedSQL, c.joinAlias)
		}
		if c.stmt.Unnest != nil && c.exprReferencesAlias(c.stmt.Where, c.unnestAlias) {
			return plan, fmt.Errorf("%w: WHERE predicates referencing UNNEST alias %q are not supported", ErrUnsupportedSQL, c.unnestAlias)
		}
		filt, err := c.lowerWhere(c.stmt.Where)
		if err != nil {
			return plan, err
		}
		plan.Filter = filt
	}

	// Compile GROUP BY keys first so SELECT / HAVING / ORDER BY can reference them.
	var groupKeyNames map[string]query.NamedExpr
	if c.hasAgg {
		groupKeyNames = make(map[string]query.NamedExpr, len(c.stmt.GroupBy))
		selectAliases := make(map[string]Expr, len(c.stmt.Select))
		selectAliasAgg := make(map[string]bool)
		ambiguousAlias := make(map[string]bool)
		for _, item := range c.stmt.Select {
			if item.Star || item.Alias == "" {
				continue
			}
			if _, exists := selectAliases[item.Alias]; exists {
				ambiguousAlias[item.Alias] = true
				continue
			}
			selectAliases[item.Alias] = item.Expr
			if containsAggregate(item.Expr) {
				selectAliasAgg[item.Alias] = true
			}
		}
		referencedInputCols := make(map[string]bool)
		for _, item := range c.stmt.Select {
			if !item.Star && item.Expr != nil {
				c.collectReferencedInputCols(item.Expr, referencedInputCols)
			}
		}
		if c.stmt.Where != nil {
			c.collectReferencedInputCols(c.stmt.Where, referencedInputCols)
		}
		gb := &query.GroupBySpec{}
		for i, ge := range c.stmt.GroupBy {
			origExpr := ge
			if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(c.stmt.Select)) {
					return plan, fmt.Errorf("%w: GROUP BY position %d is not in select list (1..%d)", ErrSyntax, lit.Val.I64, len(c.stmt.Select))
				}
				selItem := c.stmt.Select[int(lit.Val.I64)-1]
				if selItem.Star || containsAggregate(selItem.Expr) {
					return plan, fmt.Errorf("%w: GROUP BY position %d cannot reference * or an aggregate expression", ErrUnsupportedSQL, lit.Val.I64)
				}
				ge = selItem.Expr
			} else if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
				if aliasExpr, found := selectAliases[id.Parts[0]]; found && !ambiguousAlias[id.Parts[0]] && !referencedInputCols[id.Parts[0]] {
					if selectAliasAgg[id.Parts[0]] {
						return plan, fmt.Errorf("%w: GROUP BY alias %q cannot reference an aggregate expression", ErrUnsupportedSQL, id.Parts[0])
					}
					ge = aliasExpr
				}
			}
			qe, err := c.lowerExpr(ge, false)
			if err != nil {
				return plan, err
			}
			keyName := fmt.Sprintf("__grp_%d", i)
			key := query.NamedExpr{Name: keyName, Expr: qe}
			gb.Keys = append(gb.Keys, key)
			groupKeyNames[c.canonicalKey(ge)] = key
			if _, isIdent := origExpr.(*IdentExpr); isIdent && origExpr != ge {
				groupKeyNames[c.canonicalKey(origExpr)] = key
			}
		}
		plan.GroupBy = gb
	}

	// Compile SELECT list into PostProject.
	c.aliasToExpr = make(map[string]*query.Expr, len(c.stmt.Select))
	var postProject []query.NamedExpr
	joinObjColIdx := -1

	ensureJoinObjCol := func() int {
		if joinObjColIdx >= 0 {
			return joinObjColIdx
		}
		joinObjColIdx = len(postProject)
		postProject = append(postProject, query.NamedExpr{
			Name: "__join_obj_" + c.joinAlias,
			Expr: query.Field(c.joinAlias),
		})
		return joinObjColIdx
	}

	for i, item := range c.stmt.Select {
		if item.Star {
			if isExplicitZeroColumnTable(c.meta) {
				continue
			}
			if c.meta.Options.RowSchema != nil && len(c.meta.Options.RowSchema.Columns) > 0 {
				for _, col := range c.meta.Options.RowSchema.Columns {
					colName := col.Name
					ident := &IdentExpr{Parts: []string{colName}}
					qe, err := c.lowerExprWithGroup(ident, c.hasAgg, groupKeyNames)
					if err != nil {
						return plan, err
					}
					outIdx := len(c.outColumns)
					srcIdx := len(postProject)
					postProject = append(postProject, query.NamedExpr{
						Name: colName,
						Expr: qe,
					})
					c.outColumns = append(c.outColumns, colName)
					markAsPGArrayCol(&c.docBackedCols, outIdx)
					if rowSchemaHasArrayCol(c.meta.Options.RowSchema, colName) {
						markAsPGArrayCol(&c.asPGArrayCols, outIdx)
					} else if rowSchemaHasJSONBCol(c.meta.Options.RowSchema, colName) {
						markAsPGArrayCol(&c.decodedJSONCols, outIdx)
					}
					c.outColExprs = append(c.outColExprs, qe)
					c.outColIsVecDist = append(c.outColIsVecDist, false)
					if outIdx != srcIdx {
						c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
							OutColIdx:    outIdx,
							SourceColIdx: srcIdx,
							Field:        "",
						})
					}
				}
				continue
			}
			if cs := c.meta.Options.ColumnStore; cs != nil && cs.Enabled && len(cs.Columns) > 0 &&
				(c.meta.Options.Engine == collections.EngineColumn || cs.OmitPrimaryKeyIndex) {
				type starCol struct {
					label string
					path  string
				}
				pathByName := make(map[string]string, len(cs.Columns))
				for _, col := range cs.Columns {
					p := col.Path
					if p == "" {
						p = col.Name
					}
					if col.Name != "" {
						pathByName[col.Name] = p
					}
					if col.Path != "" {
						if _, exists := pathByName[col.Path]; !exists {
							pathByName[col.Path] = col.Path
						}
					}
				}
				var expanded []starCol
				if declared := documentDeclaredAndConstrainedColumns(c.meta); len(declared) > 0 {
					expanded = make([]starCol, 0, len(declared))
					for _, colName := range declared {
						p := pathByName[colName]
						if p == "" {
							p = colName
						}
						expanded = append(expanded, starCol{label: colName, path: p})
					}
				} else {
					expanded = make([]starCol, 0, len(cs.Columns))
					for _, col := range cs.Columns {
						colName := col.Name
						if colName == "" {
							colName = col.Path
						}
						p := col.Path
						if p == "" {
							p = colName
						}
						expanded = append(expanded, starCol{label: colName, path: p})
					}
				}
				for _, sc := range expanded {
					ident := &IdentExpr{Parts: []string{sc.path}}
					qe, err := c.lowerExprWithGroup(ident, c.hasAgg, groupKeyNames)
					if err != nil {
						return plan, err
					}
					outIdx := len(c.outColumns)
					srcIdx := len(postProject)
					postProject = append(postProject, query.NamedExpr{
						Name: sc.label,
						Expr: qe,
					})
					c.outColumns = append(c.outColumns, sc.label)
					markAsPGArrayCol(&c.docBackedCols, outIdx)
					c.outColExprs = append(c.outColExprs, qe)
					c.outColIsVecDist = append(c.outColIsVecDist, false)
					if outIdx != srcIdx {
						c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
							OutColIdx:    outIdx,
							SourceColIdx: srcIdx,
							Field:        "",
						})
					}
				}
				continue
			}
			if c.meta.Options.DocumentConstraints != nil && len(c.meta.Options.DocumentConstraints.Columns) > 0 {
				for _, colName := range documentDeclaredAndConstrainedColumns(c.meta) {
					ident := &IdentExpr{Parts: []string{colName}}
					qe, err := c.lowerExprWithGroup(ident, c.hasAgg, groupKeyNames)
					if err != nil {
						return plan, err
					}
					outIdx := len(c.outColumns)
					srcIdx := len(postProject)
					postProject = append(postProject, query.NamedExpr{
						Name: colName,
						Expr: qe,
					})
					c.outColumns = append(c.outColumns, colName)
					markAsPGArrayCol(&c.docBackedCols, outIdx)
					if col, _, ok := docConstraintsColumnByName(c.meta.Options.DocumentConstraints, colName); ok && col.Type == collections.RowColJSON && col.ToRowColumnDef().ArrayElementType == "" {
						markAsPGArrayCol(&c.decodedJSONCols, outIdx)
					}
					c.outColExprs = append(c.outColExprs, qe)
					c.outColIsVecDist = append(c.outColIsVecDist, false)
					if outIdx != srcIdx {
						c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
							OutColIdx:    outIdx,
							SourceColIdx: srcIdx,
							Field:        "",
						})
					}
				}
				continue
			}
			outIDIdx := len(c.outColumns)
			srcIDIdx := len(postProject)
			postProject = append(postProject,
				query.NamedExpr{Name: "_id", Expr: query.Field("_id")},
				query.NamedExpr{Name: "_doc", Expr: query.Field("_doc")},
			)
			c.docColIdx = outIDIdx + 1
			c.outColumns = append(c.outColumns, "_id", "_doc")
			markAsPGArrayCol(&c.docBackedCols, outIDIdx)
			markAsPGArrayCol(&c.docBackedCols, outIDIdx+1)
			c.outColExprs = append(c.outColExprs, query.Field("_id"), query.Field("_doc"))
			c.outColIsVecDist = append(c.outColIsVecDist, false, false)
			if outIDIdx != srcIDIdx {
				c.joinExtracts = append(c.joinExtracts,
					joinFieldExtract{OutColIdx: outIDIdx, SourceColIdx: srcIDIdx},
					joinFieldExtract{OutColIdx: outIDIdx + 1, SourceColIdx: srcIDIdx + 1},
				)
			}
			continue
		}

		colName := item.Alias
		if colName == "" {
			colName = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}

		// Check if this SELECT item is a direct reference to a joined foreign field (e.g. u.name).
		// When DISTINCT is set, project individual expressions directly so deduplication
		// compares only visible SQL columns rather than the hidden joined object.
		// Also skip this fast path when any foreign field segment contains '.' or '\' so
		// literal dotted/backslash keys flow through lowerExprWithGroup (JSON_EXTRACT_KEYS)
		// and recordJoinFieldSegments consistently (including ORDER BY alias/position).
		if c.joinAlias != "" && !c.hasAgg && !c.stmt.Distinct {
			if id, ok := item.Expr.(*IdentExpr); ok {
				if fSegs, ok := c.matchJoinFieldSegments(id); ok && !segmentsHavePathSeparator(fSegs) {
					fField := strings.Join(fSegs, ".")
					if _, needsDecode := rowSchemaArrayReadDecodeTarget(c.joinSchema, fField); !needsDecode {
						c.recordJoinField(fField)
						srcIdx := ensureJoinObjCol()
						outIdx := len(c.outColumns)
						c.outColumns = append(c.outColumns, colName)
						markAsPGArrayCol(&c.docBackedCols, outIdx)
						if rowSchemaHasArrayCol(c.joinSchema, fField) {
							markAsPGArrayCol(&c.asPGArrayCols, outIdx)
						} else if rowSchemaHasJSONBCol(c.joinSchema, fField) {
							markAsPGArrayCol(&c.asJSONBCols, outIdx)
							markAsPGArrayCol(&c.decodedJSONCols, outIdx)
						}
						jExpr := query.Field(c.joinAlias + "." + fField)
						c.outColExprs = append(c.outColExprs, jExpr)
						c.outColIsVecDist = append(c.outColIsVecDist, false)
						c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
							OutColIdx:    outIdx,
							SourceColIdx: srcIdx,
							Field:        fField,
						})
						if item.Alias != "" {
							c.registerSelectAlias(item.Alias, jExpr, false)
						}
						continue
					}
				}
			}
		}

		isPGArrayOut := exprProducesPGArray(item.Expr, func(id *IdentExpr) bool {
			if fField, ok := c.matchJoinField(id); ok {
				return rowSchemaHasArrayCol(c.joinSchema, fField)
			}
			return rowSchemaHasArrayCol(c.meta.Options.RowSchema, c.stripPrimaryPrefix(id.Path()))
		})
		qe, err := c.lowerExprWithGroup(item.Expr, c.hasAgg, groupKeyNames)
		if err != nil {
			return plan, err
		}
		outIdx := len(c.outColumns)
		srcIdx := len(postProject)
		postProject = append(postProject, query.NamedExpr{
			Name: colName,
			Expr: qe,
		})
		c.outColumns = append(c.outColumns, colName)
		if isPGArrayOut || (qe != nil && qe.Kind == query.ExprFieldRef && rowSchemaHasArrayCol(c.meta.Options.RowSchema, qe.Path)) {
			markAsPGArrayCol(&c.asPGArrayCols, outIdx)
		} else if classifySQLJSONBExpr(item.Expr, c.lookupColumnType) == sqlJSONBYes {
			markAsPGArrayCol(&c.asJSONBCols, outIdx)
		}
		if exprIsJSON(item.Expr, c.isDecodedJSONIdent) {
			markAsPGArrayCol(&c.decodedJSONCols, outIdx)
		}
		if _, isIdent := item.Expr.(*IdentExpr); isIdent && isLoweredDocBackedExpr(qe, groupKeyNames) {
			markAsPGArrayCol(&c.docBackedCols, outIdx)
		}
		orderExpr := qe
		isVecDist := exprContainsVectorDistance(item.Expr)
		c.outColExprs = append(c.outColExprs, orderExpr)
		c.outColIsVecDist = append(c.outColIsVecDist, isVecDist)
		if outIdx != srcIdx {
			// Record pass-through mapping when join extracts shifted indices.
			c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
				OutColIdx:    outIdx,
				SourceColIdx: srcIdx,
				Field:        "",
			})
		}
		if item.Alias != "" {
			c.registerSelectAlias(item.Alias, orderExpr, isVecDist)
		}
	}

	// If any joinExtracts were added, ensure all non-join columns also have an
	// entry in joinExtracts? Actually, cleaner: if len(c.joinExtracts) > 0,
	// we rebuild a dense mapping of length len(c.outColumns) in rows.go.
	// Let's track dense projection entries directly when joinExtracts is non-empty!
	if len(c.joinExtracts) > 0 {
		dense := make([]joinFieldExtract, len(c.outColumns))
		assigned := make([]bool, len(c.outColumns))
		for _, je := range c.joinExtracts {
			dense[je.OutColIdx] = je
			assigned[je.OutColIdx] = true
		}
		for i := range dense {
			if !assigned[i] {
				dense[i] = joinFieldExtract{OutColIdx: i, SourceColIdx: i}
			}
		}
		c.joinExtracts = dense
	}

	if plan.Lookup != nil {
		for _, item := range c.stmt.Select {
			if !item.Star {
				c.collectForeignFields(item.Expr)
			}
		}
		for _, ge := range c.stmt.GroupBy {
			c.collectForeignFields(ge)
		}
		c.collectForeignFields(c.stmt.Having)
		for _, ob := range c.stmt.OrderBy {
			c.collectForeignFields(ob.Expr)
		}
		if !c.joinNeedsFullObj && len(c.joinFieldsNeeded) > 0 {
			plan.Lookup.ForeignFields = c.joinFieldsNeeded
		}
	}

	// HAVING.
	if c.stmt.Having != nil {
		he, err := c.lowerExprWithGroup(c.stmt.Having, true, groupKeyNames)
		if err != nil {
			return plan, err
		}
		plan.Having = he
	}

	// ORDER BY.
	for _, ob := range c.stmt.OrderBy {
		var qe *query.Expr
		refsVecDist := false
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(c.outColExprs)) {
				return plan, fmt.Errorf("%w: ORDER BY position %d is not in select list (1..%d)", ErrSyntax, lit.Val.I64, len(c.outColExprs))
			}
			pos := int(lit.Val.I64)
			qe = c.outColExprs[pos-1]
			refsVecDist = c.outColIsVecDist[pos-1]
		}
		if qe == nil {
			if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
				if c.ambiguousSelectAlias[id.Parts[0]] {
					return plan, fmt.Errorf("%w: ORDER BY alias %q is ambiguous", ErrSyntax, id.Parts[0])
				}
				if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
					qe = aliased
					refsVecDist = c.aliasIsVecDist[id.Parts[0]]
				}
			}
		}
		if qe == nil {
			var err error
			refsVecDist = exprContainsVectorDistance(ob.Expr)
			if fn, isFn := ob.Expr.(*FuncExpr); isFn && fn.Name == "VECTOR_DISTANCE" {
				c.inBareOrderBy = true
			}
			qe, err = c.lowerExprWithGroup(ob.Expr, c.hasAgg, groupKeyNames)
			c.inBareOrderBy = false
			if err != nil {
				return plan, err
			}
		}
		if ob.Desc && refsVecDist {
			return plan, fmt.Errorf("%w: ORDER BY VECTOR_DISTANCE(...) DESC is not supported (vector search selects nearest neighbors in ascending distance order)", ErrUnsupportedSQL)
		}
		nullsLast := ob.NullsLast
		if !ob.HasNullsOrder {
			// Standard SQL default: ASC puts NULLS LAST, DESC puts NULLS FIRST.
			nullsLast = !ob.Desc
		}
		spec := query.OrderBySpec{
			Expr:      qe,
			Desc:      ob.Desc,
			NullsLast: nullsLast,
		}
		// If simple field ref, also populate Field for planner fast-path recognition
		// (e.g. Late-Materialized Top-N).
		if qe != nil && qe.Kind == query.ExprFieldRef {
			spec.Field = qe.Path
		}
		plan.OrderBy = append(plan.OrderBy, spec)
	}

	// Finalize GroupBy aggregates.
	if plan.GroupBy != nil {
		plan.GroupBy.Aggs = c.aggs
	}
	if plan.Lookup != nil && c.joinNeedsRawDoc {
		rawAlias := c.joinRawDocAlias()
		plan.Lookup.RawDocAs = rawAlias
		if !c.joinRawDocFull && len(c.joinRawDocFields) > 0 {
			plan.Lookup.RawDocFields = c.joinRawDocFields
		}
		if c.joinGroupNeedsRawDoc && plan.GroupBy != nil {
			hasRawAgg := false
			for _, agg := range plan.GroupBy.Aggs {
				if agg.Name == rawAlias {
					hasRawAgg = true
					break
				}
			}
			if !hasRawAgg {
				// Carry a representative raw document via AggFirst instead of
				// adding it to GroupBy.Keys so group membership never splits.
				plan.GroupBy.Aggs = append(plan.GroupBy.Aggs, query.AggSpec{
					Name: rawAlias,
					Op:   query.AggFirst,
					Expr: query.Field(rawAlias),
				})
			}
		}
	}
	if plan.Lookup != nil && c.joinNeedsRawBSONDoc {
		rawBSONAlias := c.joinRawBSONDocAlias()
		plan.Lookup.RawBSONDocAs = rawBSONAlias
		if c.joinGroupNeedsRawBSONDoc && plan.GroupBy != nil {
			hasRawAgg := false
			for _, agg := range plan.GroupBy.Aggs {
				if agg.Name == rawBSONAlias {
					hasRawAgg = true
					break
				}
			}
			if !hasRawAgg {
				plan.GroupBy.Aggs = append(plan.GroupBy.Aggs, query.AggSpec{
					Name: rawBSONAlias,
					Op:   query.AggFirst,
					Expr: query.Field(rawBSONAlias),
				})
			}
		}
	}
	if c.primaryGroupNeedsRawBSONDoc && plan.GroupBy != nil {
		rawBSONAlias := c.primaryRawBSONDocAlias()
		hasRawAgg := false
		for _, agg := range plan.GroupBy.Aggs {
			if agg.Name == rawBSONAlias {
				hasRawAgg = true
				break
			}
		}
		if !hasRawAgg {
			plan.GroupBy.Aggs = append(plan.GroupBy.Aggs, query.AggSpec{
				Name: rawBSONAlias,
				Op:   query.AggFirst,
				Expr: query.Field(query.PrimaryRawBSONDocField),
			})
		}
	}
	plan.PostProject = postProject
	c.cb1b5TryLowerDistinctToGroupBy(&plan, postProject)
	if plan.Distinct && len(c.asTextCols) > 0 {
		c.postDistinct = true
		c.postLimit = plan.Limit
		c.postOffset = plan.Offset
		plan.Distinct = false
		plan.Limit = 0
		plan.Offset = 0
	}

	// Reject aggregates, DISTINCT, and incompatible ORDER BY combined with TopK-ranked
	// search so results are never silently truncated before deduplication or re-sorting.
	if c.textSearch != nil || c.vectorSearch != nil {
		if c.hasAgg {
			return plan, fmt.Errorf("%w: aggregates/GROUP BY cannot be combined with ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if c.stmt.Distinct {
			return plan, fmt.Errorf("%w: SELECT DISTINCT cannot be combined with TopK ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if plan.Lookup != nil || plan.Unnest != nil {
			return plan, fmt.Errorf("%w: JOIN/UNNEST cannot be combined with TopK ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if len(plan.OrderBy) > 1 {
			return plan, fmt.Errorf("%w: multi-column ORDER BY is not supported with TopK ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if len(plan.OrderBy) == 1 {
			ob := plan.OrderBy[0]
			compatible := false
			if c.textSearch != nil && c.vectorSearch != nil {
				// Hybrid RRF: allow score DESC or VECTOR_DISTANCE ASC.
				compatible = (ob.Desc && exprIsScoreRef(ob.Expr)) || (!ob.Desc && exprIsVectorDistanceOrder(ob.Expr))
			} else if c.vectorSearch != nil {
				// Vector ANN: allow VECTOR_DISTANCE ASC only.
				compatible = !ob.Desc && exprIsVectorDistanceOrder(ob.Expr)
			} else {
				// Text BM25F: allow BM25_SCORE() DESC only.
				compatible = ob.Desc && exprIsScoreRef(ob.Expr)
			}
			if !compatible {
				return plan, fmt.Errorf("%w: ORDER BY conflicts with TopK ranked search ordering", ErrUnsupportedSQL)
			}
		}
	}

	// Attach TextSearch / VectorSearch / HybridSearch.
	if c.textSearch != nil || c.vectorSearch != nil {
		lim := plan.Limit
		if lim <= 0 {
			lim = 10
		}
		topK := plan.Offset + lim
		if c.textSearch != nil && c.vectorSearch != nil {
			if c.vectorDistanceExposed {
				return plan, fmt.Errorf("%w: projecting or filtering by VECTOR_DISTANCE() in a hybrid MATCH + VECTOR_DISTANCE query is not supported (use ORDER BY VECTOR_DISTANCE(...) for hybrid RRF ranking)", ErrUnsupportedSQL)
			}
			c.textSearch.TopK = topK
			c.vectorSearch.TopK = topK
			plan.HybridSearch = &query.HybridSearchSpec{
				Text:   c.textSearch,
				Vector: c.vectorSearch,
				TopK:   topK,
			}
		} else if c.vectorSearch != nil {
			c.vectorSearch.TopK = topK
			plan.VectorSearch = c.vectorSearch
		} else {
			c.textSearch.TopK = topK
			plan.TextSearch = c.textSearch
		}
	}

	return plan, nil
}

func (c *selectCompiler) stripPrimaryPrefix(path string) string {
	if c.primaryAlias != "" {
		if strings.HasPrefix(path, c.primaryAlias+".") {
			return path[len(c.primaryAlias)+1:]
		}
	}
	if c.joinAlias != "" && strings.HasPrefix(path, c.joinAlias+".") {
		return path
	}
	if c.unnestAlias != "" && strings.HasPrefix(path, c.unnestAlias+".") {
		return path
	}
	if c.primaryTable != "" {
		if strings.HasPrefix(path, c.primaryTable+".") {
			return path[len(c.primaryTable)+1:]
		}
		if !strings.Contains(c.primaryTable, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
			rest := path[7:]
			if strings.HasPrefix(rest, c.primaryTable+".") {
				return rest[len(c.primaryTable)+1:]
			}
		}
	}
	if c.joinTable != "" && c.joinAlias != "" {
		if c.joinTable != c.joinAlias && c.isForeignPrefix(c.joinTable) {
			if path == c.joinTable {
				return c.joinAlias
			}
			if strings.HasPrefix(path, c.joinTable+".") {
				return c.joinAlias + path[len(c.joinTable):]
			}
		}
		if !strings.Contains(c.joinTable, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
			rest := path[7:]
			if strings.HasPrefix(rest, c.joinTable+".") {
				return c.joinAlias + rest[len(c.joinTable):]
			}
		}
	}
	return path
}

func segmentsHavePathSeparator(segs []string) bool {
	for _, s := range segs {
		if strings.IndexByte(s, '.') >= 0 || strings.IndexByte(s, '\\') >= 0 {
			return true
		}
	}
	return false
}

func (c *selectCompiler) matchesPrimaryQualifier(parts []string) bool {
	if len(parts) < 2 {
		return false
	}
	if c.primaryAlias != "" && parts[0] == c.primaryAlias {
		return true
	}
	if c.joinAlias != "" && parts[0] == c.joinAlias {
		return false
	}
	if c.unnestAlias != "" && parts[0] == c.unnestAlias {
		return false
	}
	if c.primaryTable != "" {
		if parts[0] == c.primaryTable {
			return true
		}
		if strings.Contains(c.primaryTable, ".") {
			if len(parts) >= 3 && parts[0]+"."+parts[1] == c.primaryTable {
				return true
			}
		} else if len(parts) >= 3 && strings.EqualFold(parts[0], "public") && parts[1] == c.primaryTable {
			return true
		}
	}
	return false
}

func (c *selectCompiler) matchJoinFieldSegments(id *IdentExpr) ([]string, bool) {
	if id == nil || len(id.Parts) < 2 {
		return nil, false
	}
	resolveForeignSegs := func(segs []string) []string {
		if len(segs) == 1 {
			if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(c.joinMeta, segs[0]); ok {
				return strings.Split(mappedPath, ".")
			}
		}
		return segs
	}
	if c.joinAlias != "" && id.Parts[0] == c.joinAlias {
		return resolveForeignSegs(id.Parts[1:]), true
	}
	// Explicit primary alias or primary table qualification takes precedence
	// over falling back to the physical joined table name (e.g. primary aliased
	// as "public" or self-join SELECT public.t.id FROM t AS l JOIN t AS r).
	if c.matchesPrimaryQualifier(id.Parts) {
		return nil, false
	}
	if c.isForeignPrefix(id.Parts[0]) {
		return resolveForeignSegs(id.Parts[1:]), true
	}
	if c.joinTable != "" {
		if strings.Contains(c.joinTable, ".") {
			if len(id.Parts) >= 3 && id.Parts[0]+"."+id.Parts[1] == c.joinTable {
				return resolveForeignSegs(id.Parts[2:]), true
			}
		} else if len(id.Parts) >= 3 && strings.EqualFold(id.Parts[0], "public") && id.Parts[1] == c.joinTable {
			return resolveForeignSegs(id.Parts[2:]), true
		}
	}
	return nil, false
}

func (c *selectCompiler) matchJoinField(e Expr) (string, bool) {
	id, ok := e.(*IdentExpr)
	if !ok {
		return "", false
	}
	segs, ok := c.matchJoinFieldSegments(id)
	if !ok {
		return "", false
	}
	return strings.Join(segs, "."), true
}

func (c *selectCompiler) recordJoinFieldSegments(segs []string) {
	if len(segs) == 0 {
		return
	}
	for _, s := range segs {
		if s == "" || s == "_id" || strings.Contains(s, `\`) {
			// Foreign "_id" may live only in primary record metadata (JSON/template-v1),
			// and literal backslash keys cannot be passed unescaped into
			// Lookup.ForeignFields / NewRowFieldProjector without being interpreted as
			// path escapes; decode full foreign objects instead.
			c.joinNeedsFullObj = true
			return
		}
	}
	enc := encodeProjectorSegments(segs)
	if c.joinFieldsSeen == nil {
		c.joinFieldsSeen = make(map[string]struct{})
	}
	if _, ok := c.joinFieldsSeen[enc]; !ok {
		c.joinFieldsSeen[enc] = struct{}{}
		c.joinFieldsNeeded = append(c.joinFieldsNeeded, enc)
	}
}

func (c *selectCompiler) recordJoinField(field string) {
	if field == "" {
		return
	}
	if field == "_id" || strings.Contains(field, `\`) {
		// Foreign "_id" may live only in primary record metadata (JSON/template-v1),
		// and literal backslash keys cannot be passed unescaped into
		// Lookup.ForeignFields / NewRowFieldProjector without being interpreted as
		// path escapes; decode full foreign objects instead.
		c.joinNeedsFullObj = true
		return
	}
	if c.joinFieldsSeen == nil {
		c.joinFieldsSeen = make(map[string]struct{})
	}
	if _, ok := c.joinFieldsSeen[field]; !ok {
		c.joinFieldsSeen[field] = struct{}{}
		c.joinFieldsNeeded = append(c.joinFieldsNeeded, field)
	}
}

func (c *selectCompiler) resolveJoinOnIdents(leftID, rightID *IdentExpr) (localField, foreignField string, err error) {
	leftFF, leftIsForeign := c.matchJoinFieldSegments(leftID)
	rightFF, rightIsForeign := c.matchJoinFieldSegments(rightID)
	if leftIsForeign && rightIsForeign {
		return "", "", fmt.Errorf("%w: JOIN ON must reference one local and one foreign operand (got %s = %s)", ErrUnsupportedSQL, leftID.Path(), rightID.Path())
	}
	var localID *IdentExpr
	var localSegs, foreignSegs []string
	switch {
	case rightIsForeign:
		localID = leftID
		localSegs = c.stripPrimaryParts(leftID.Parts)
		foreignSegs = rightFF
	case leftIsForeign:
		localID = rightID
		localSegs = c.stripPrimaryParts(rightID.Parts)
		foreignSegs = leftFF
	default:
		return "", "", fmt.Errorf("%w: JOIN ON must reference joined table %q (got %s = %s)", ErrSyntax, c.joinAlias, leftID.Path(), rightID.Path())
	}
	if len(localSegs) == 1 {
		if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(c.meta, localSegs[0]); ok {
			localSegs = strings.Split(mappedPath, ".")
		}
	}
	if c.unnestAlias != "" && (c.matchesPrimaryQualifier(localID.Parts) || len(localSegs) > 1) && primaryPathCollidesVirtualAlias(localSegs, c.unnestAlias) {
		return "", "", fmt.Errorf("%w: primary-qualified JOIN ON key %s collides with UNNEST alias %q and requires execution via database/sql rather than CompileSelect", ErrUnsupportedSQL, localID.Path(), c.unnestAlias)
	}
	if segmentsHavePathSeparator(localSegs) || segmentsHavePathSeparator(foreignSegs) {
		return "", "", fmt.Errorf("%w: JOIN ON keys with literal path separators require execution via database/sql rather than CompileSelect", ErrUnsupportedSQL)
	}
	return strings.Join(localSegs, "."), strings.Join(foreignSegs, "."), nil
}

func (c *selectCompiler) lowerWhere(e Expr) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}
	// Check for MATCH(field_or_index, query) predicate.
	if fn, ok := e.(*FuncExpr); ok && fn.Name == "MATCH" {
		if err := c.registerTextSearch(fn); err != nil {
			return nil, err
		}
		return nil, nil
	}
	// Flatten AND conjunctions containing MATCH(...).
	if bin, ok := e.(*BinaryExpr); ok && bin.Op == query.OpAnd {
		l, err := c.lowerWhere(bin.Left)
		if err != nil {
			return nil, err
		}
		r, err := c.lowerWhere(bin.Right)
		if err != nil {
			return nil, err
		}
		if l == nil {
			return r, nil
		}
		if r == nil {
			return l, nil
		}
		return query.And(l, r), nil
	}
	return c.lowerExpr(e, false)
}

func (c *selectCompiler) registerTextSearch(fn *FuncExpr) error {
	if len(fn.Args) != 2 {
		return fmt.Errorf("%w: MATCH requires 2 arguments: MATCH(field_or_index, query)", ErrSyntax)
	}
	target, err := c.extractIdentOrString(fn.Args[0])
	if err != nil {
		return fmt.Errorf("%w: MATCH first argument must be an index or field name: %v", ErrSyntax, err)
	}
	qVal, err := c.evalStaticValue(fn.Args[1])
	if err != nil {
		return fmt.Errorf("%w: MATCH query must be a string literal or parameter: %v", ErrSyntax, err)
	}
	if qVal.Kind != query.KindString {
		return fmt.Errorf("%w: MATCH query must be a string", ErrSyntax)
	}
	idxName, err := c.resolveTextIndex(target)
	if err != nil {
		return err
	}
	if c.textSearch != nil {
		return fmt.Errorf("%w: multiple MATCH predicates are not supported in a single query", ErrUnsupportedSQL)
	}
	c.textSearch = &query.TextSearchSpec{
		IndexName: idxName,
		Query:     qVal.AsString(),
	}
	return nil
}

func float32SlicesEqual(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *selectCompiler) registerVectorSearch(fn *FuncExpr) (*query.Expr, error) {
	if len(fn.Args) < 2 || len(fn.Args) > 3 {
		return nil, fmt.Errorf("%w: VECTOR_DISTANCE requires 2 or 3 arguments", ErrSyntax)
	}
	target, err := c.extractIdentOrString(fn.Args[0])
	if err != nil {
		return nil, fmt.Errorf("%w: VECTOR_DISTANCE first argument must be an index or field name: %v", ErrSyntax, err)
	}
	vec, err := c.evalVectorArg(fn.Args[1])
	if err != nil {
		return nil, err
	}
	idxDef, err := c.resolveVectorIndex(target)
	if err != nil {
		return nil, err
	}
	reqMetric := idxDef.Metric
	if len(fn.Args) == 3 {
		mv, err := c.evalStaticValue(fn.Args[2])
		if err != nil || mv.Kind != query.KindString {
			return nil, fmt.Errorf("%w: VECTOR_DISTANCE metric must be a string ('cosine', 'l2', 'dot', or 'inner_product')", ErrSyntax)
		}
		metricStr := strings.ToLower(strings.TrimSpace(mv.AsString()))
		switch metricStr {
		case "cosine":
			reqMetric = collections.VectorMetricCosine
		case "l2", "euclidean":
			reqMetric = collections.VectorMetricL2
		case "ip", "inner_product", "dot":
			reqMetric = collections.VectorMetricInnerProduct
		default:
			return nil, fmt.Errorf("%w: unsupported VECTOR_DISTANCE metric %q", ErrUnsupportedSQL, metricStr)
		}
		if reqMetric != idxDef.Metric {
			return nil, fmt.Errorf("%w: VECTOR_DISTANCE metric %q does not match vector index %q metric %q", ErrUnsupportedSQL, metricStr, idxDef.Name, idxDef.Metric.String())
		}
	}
	metric := reqMetric.String()
	if !c.inBareOrderBy {
		c.vectorDistanceExposed = true
	}
	if c.vectorSearch != nil {
		if c.vectorSearch.IndexName != idxDef.Name || c.vectorMetric != metric || !float32SlicesEqual(c.vectorSearch.Query, vec) {
			return nil, fmt.Errorf("%w: conflicting VECTOR_DISTANCE calls are not supported in a single query", ErrUnsupportedSQL)
		}
	} else {
		var efSearch int
		var queryMode collections.VectorIndexQueryMode
		var quantIdxName string
		var rerankCand int
		if c.sessionLookup != nil {
			if raw, ok := c.sessionLookup("hnsw.ef_search"); ok {
				if v, parseErr := strconv.Atoi(strings.TrimSpace(raw)); parseErr == nil && v > 0 {
					efSearch = v
				}
			}
			if raw, ok := c.sessionLookup("hnsw.query_mode"); ok {
				switch strings.ToLower(strings.TrimSpace(raw)) {
				case "exact":
					queryMode = collections.VectorIndexQueryModeExact
				case "quantized_only":
					queryMode = collections.VectorIndexQueryModeQuantizedOnly
				case "quantized_rerank":
					queryMode = collections.VectorIndexQueryModeQuantizedRerank
				}
			}
			if raw, ok := c.sessionLookup("hnsw.quantized_index"); ok {
				quantIdxName = strings.TrimSpace(raw)
			}
			if raw, ok := c.sessionLookup("hnsw.rerank_candidates"); ok {
				if v, parseErr := strconv.Atoi(strings.TrimSpace(raw)); parseErr == nil && v > 0 {
					rerankCand = v
				}
			}
		}
		if queryMode != collections.VectorIndexQueryModeQuantizedRerank {
			rerankCand = 0
		}
		if queryMode != collections.VectorIndexQueryModeQuantizedOnly && queryMode != collections.VectorIndexQueryModeQuantizedRerank {
			quantIdxName = ""
		} else if quantIdxName == "" && len(idxDef.QuantizedIndexes) > 0 {
			quantIdxName = idxDef.QuantizedIndexes[0].Name
		}
		c.vectorSearch = &query.VectorSearchSpec{
			IndexName:                 idxDef.Name,
			Query:                     vec,
			EfSearch:                  efSearch,
			QueryMode:                 queryMode,
			QuantizedIndexName:        quantIdxName,
			QuantizedRerankCandidates: rerankCand,
		}
		c.vectorMetric = metric
	}
	// TreeDB vector search scores are higher-is-closer for all metrics:
	// - cosine: _score = cosine_similarity -> distance = 1.0 - _score
	// - l2:     _score = -l2_squared       -> distance = -_score
	// - ip:     _score = inner_product     -> distance = -_score
	if reqMetric == collections.VectorMetricL2 || reqMetric == collections.VectorMetricInnerProduct {
		return query.Neg(query.Field("_score")), nil
	}
	return query.Bin(query.OpSub, query.Lit(query.Float64Value(1.0)), query.Field("_score")), nil
}

func metaHasCustomColumnJSONPath(meta collections.CollectionMeta) bool {
	if meta.Options.RowSchema != nil || meta.Options.ColumnStore == nil {
		return false
	}
	for _, col := range meta.Options.ColumnStore.Columns {
		if col.Path != "" && col.Name != "" && col.Path != col.Name {
			return true
		}
	}
	return false
}

func (c *selectCompiler) resolveTextIndex(target string) (string, error) {
	target = c.stripPrimaryPrefix(target)
	for _, idx := range c.meta.TextIndexes {
		if idx.Name == target {
			return idx.Name, nil
		}
	}
	fieldTarget := target
	if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(c.meta, target); ok {
		fieldTarget = mappedPath
	}
	for _, idx := range c.meta.TextIndexes {
		for _, f := range idx.Fields {
			if f.Field == fieldTarget || f.Field == target {
				return idx.Name, nil
			}
		}
	}
	if len(c.meta.TextIndexes) == 1 && target == "" {
		return c.meta.TextIndexes[0].Name, nil
	}
	return "", fmt.Errorf("%w: no text index matching %q on collection %q", ErrUnsupportedSQL, target, c.meta.Name)
}

func (c *selectCompiler) resolveVectorIndex(target string) (collections.VectorIndexDefinition, error) {
	target = c.stripPrimaryPrefix(target)
	for _, idx := range c.meta.VectorIndexes {
		if idx.Name == target {
			return idx, nil
		}
	}
	fieldTarget := target
	if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(c.meta, target); ok {
		fieldTarget = mappedPath
	}
	for _, idx := range c.meta.VectorIndexes {
		if idx.Field == fieldTarget || idx.Field == target {
			return idx, nil
		}
	}
	if len(c.meta.VectorIndexes) == 1 && target == "" {
		return c.meta.VectorIndexes[0], nil
	}
	return collections.VectorIndexDefinition{}, fmt.Errorf("%w: no vector index matching %q on collection %q", ErrUnsupportedSQL, target, c.meta.Name)
}

func (c *selectCompiler) lowerExpr(e Expr, inPostGroup bool) (*query.Expr, error) {
	return c.lowerExprWithGroup(e, inPostGroup, nil)
}

func (c *selectCompiler) lowerExprWithGroup(e Expr, inPostGroup bool, groupKeyNames map[string]query.NamedExpr) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}

	// If inPostGroup, check if the expression matches a GROUP BY key.
	if inPostGroup && groupKeyNames != nil {
		if key, ok := groupKeyNames[c.canonicalKey(e)]; ok {
			return query.Field(key.Name), nil
		}
	}

	switch n := e.(type) {
	case *LiteralExpr:
		return query.Lit(n.Val), nil

	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(c.params) {
			return nil, fmt.Errorf("%w: parameter index %d out of range (have %d)", ErrSyntax, n.Index+1, len(c.params))
		}
		return query.Param(n.Index), nil

	case *IdentExpr:
		if inPostGroup && len(n.Parts) == 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[n.Parts[0]] {
			if aliased, found := c.aliasToExpr[n.Parts[0]]; found {
				return aliased, nil
			}
		}
		if inPostGroup && len(n.Parts) > 1 {
			if groupKeyNames != nil {
				for k := len(n.Parts) - 1; k >= 1; k-- {
					var qParts []bool
					if len(n.quotedParts) > 0 {
						qParts = n.quotedParts[:min(k, len(n.quotedParts))]
					}
					prefix := &IdentExpr{Parts: n.Parts[:k], quotedParts: qParts}
					if key, found := groupKeyNames[c.canonicalKey(prefix)]; found {
						if segmentsHavePathSeparator(n.Parts[k:]) {
							if key.Expr != nil && key.Expr.Kind == query.ExprFieldRef {
								return makeJSONExtractKeysStrictExpr(query.Field(key.Name), n.Parts[k:]), nil
							}
							return makeJSONExtractKeysExpr(query.Field(key.Name), n.Parts[k:]), nil
						}
						return query.Field(key.Name + "." + strings.Join(n.Parts[k:], ".")), nil
					}
				}
			}
			if c.aliasToExpr != nil && !c.ambiguousSelectAlias[n.Parts[0]] {
				if aliased, found := c.aliasToExpr[n.Parts[0]]; found {
					if segmentsHavePathSeparator(n.Parts[1:]) {
						if aliased.Kind == query.ExprFieldRef {
							isDocBacked := true
							if groupKeyNames != nil {
								for _, gk := range groupKeyNames {
									if gk.Name == aliased.Path {
										isDocBacked = gk.Expr != nil && gk.Expr.Kind == query.ExprFieldRef
										break
									}
								}
							}
							if isDocBacked {
								return makeJSONExtractKeysStrictExpr(aliased, n.Parts[1:]), nil
							}
						}
						return makeJSONExtractKeysExpr(aliased, n.Parts[1:]), nil
					}
					if aliased.Kind == query.ExprFieldRef {
						return query.Field(aliased.Path + "." + strings.Join(n.Parts[1:], ".")), nil
					}
					return query.Call("JSON_EXTRACT", aliased, query.Lit(query.StringValue("$."+strings.Join(n.Parts[1:], ".")))), nil
				}
			}
		}
		if fParts, ok := c.matchJoinFieldSegments(n); ok {
			var baseExpr *query.Expr
			needsLiteralExtract := false
			for _, p := range fParts {
				if strings.IndexByte(p, '.') >= 0 || strings.IndexByte(p, '\\') >= 0 {
					needsLiteralExtract = true
					break
				}
			}
			if needsLiteralExtract {
				baseExpr = makeJSONExtractKeysStrictExpr(query.Field(c.joinAlias), fParts)
			} else {
				baseExpr = query.Field(c.joinAlias + "." + strings.Join(fParts, "."))
			}
			if len(fParts) == 1 {
				if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(c.joinSchema, fParts[0]); needsDecode {
					return query.Call("CAST", baseExpr, query.Lit(query.StringValue(castTarget))), nil
				}
			}
			return baseExpr, nil
		}
		parts := c.stripPrimaryParts(n.Parts)
		if c.unnestAlias != "" && c.unnestDecodeTarget != "" && len(n.Parts) == 1 && n.Parts[0] == c.unnestAlias {
			return query.Call("CAST", query.Field(n.Parts[0]), query.Lit(query.StringValue(c.unnestDecodeTarget))), nil
		}
		if c.unnestAlias != "" && len(n.Parts) >= 2 && n.Parts[0] == c.unnestAlias && !c.matchesPrimaryQualifier(n.Parts) {
			uParts := n.Parts[1:]
			needsLiteralExtract := false
			for _, p := range uParts {
				if strings.IndexByte(p, '.') >= 0 || strings.IndexByte(p, '\\') >= 0 {
					needsLiteralExtract = true
					break
				}
			}
			if needsLiteralExtract {
				return makeJSONExtractKeysStrictExpr(query.Field(c.unnestAlias), uParts), nil
			}
			return query.Field(c.unnestAlias + "." + strings.Join(uParts, ".")), nil
		}
		// If an explicitly primary-qualified path starts with the same name as
		// a Lookup or Unnest virtual alias (e.g. `SELECT public.rhs."a.b" FROM
		// lhs AS public JOIN rhs`), reading `query.Field("rhs.a\\.b")` would be
		// shadowed by activeVirtual["rhs"] in query.Compile. Extract directly
		// from the primary document "_doc" with literal key segments instead.
		effParts := parts
		mappedPrimaryPath := false
		if len(parts) == 1 {
			if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(c.meta, parts[0]); ok {
				effParts = strings.Split(mappedPath, ".")
				mappedPrimaryPath = true
			}
		}
		if len(effParts) > 0 && (c.matchesPrimaryQualifier(n.Parts) || mappedPrimaryPath) &&
			(primaryPathCollidesVirtualAlias(effParts, c.joinAlias) || primaryPathCollidesVirtualAlias(effParts, c.unnestAlias)) {
			baseExpr := makeJSONExtractKeysStrictExpr(query.Field(query.PrimaryRawDocField), effParts)
			if len(effParts) == 1 {
				if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(c.meta.Options.RowSchema, effParts[0]); needsDecode {
					return query.Call("CAST", baseExpr, query.Lit(query.StringValue(castTarget))), nil
				}
			}
			return baseExpr, nil
		}
		if len(parts) == 1 {
			if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(c.meta.Options.RowSchema, parts[0]); needsDecode {
				return query.Call("CAST", query.Field(c.resolveIdentProjectorPath(n)), query.Lit(query.StringValue(castTarget))), nil
			}
		}
		return query.Field(c.resolveIdentProjectorPath(n)), nil

	case *JSONPathExpr:
		// Collect the contiguous JSON arrow chain once from outermost n inward
		// (stopping below n at any intermediate ->> operator) so lowering an
		// n-link chain runs in O(n) rather than re-walking every prefix.
		links := []*JSONPathExpr{n}
		baseNode := n.Target
		for {
			inner, ok := baseNode.(*JSONPathExpr)
			if !ok || inner.AsText {
				break
			}
			links = append(links, inner)
			baseNode = inner.Target
		}
		for l, r := 0, len(links)-1; l < r; l, r = l+1, r-1 {
			links[l], links[r] = links[r], links[l]
		}
		for _, link := range links {
			for _, seg := range link.Path {
				if seg == "" || strings.Contains(seg, ".") {
					return nil, fmt.Errorf("%w: JSON path key %q containing '.' or empty segment is not supported", ErrUnsupportedSQL, seg)
				}
			}
		}

		// Resolve the base once and determine whether direct projected field
		// paths can be incrementally extended along the chain.
		var curExpr *query.Expr
		var directPrefix string
		directEligible := false
		startLink := 0

		// If inPostGroup, check whether any intermediate JSON arrow prefix
		// matches a GROUP BY key so post-group projections reuse the grouped
		// slot (preferring the outermost matching link, matching recursive
		// lowerExprWithGroup) while preserving O(n) chain lowering.
		if inPostGroup && len(groupKeyNames) > 0 && len(links) > 1 {
			maxJPKeyLen := 0
			for k := range groupKeyNames {
				if strings.HasPrefix(k, "jp:") && len(k) > maxJPKeyLen {
					maxJPKeyLen = len(k)
				}
			}
			if maxJPKeyLen > 0 {
				ck := c.canonicalKey(baseNode)
				for i := 0; i < len(links)-1 && len(ck) <= maxJPKeyLen; i++ {
					jp := encodeCanonicalIdentSegments(links[i].Path)
					ck = fmt.Sprintf("jp:%v:%s:%d:%s", links[i].AsText, ck, len(jp), jp)
					if key, found := groupKeyNames[ck]; found {
						curExpr = query.Field(key.Name)
						startLink = i + 1
					}
				}
			}
		}

		if curExpr != nil {
			// Matched an intermediate GROUP BY expression above; lower the
			// remaining suffix via literal JSON_EXTRACT_KEYS below.
		} else if id, ok := baseNode.(*IdentExpr); ok {
			firstLink := links[0]
			firstEnc := encodeProjectorSegments(firstLink.Path)
			if inPostGroup && groupKeyNames != nil {
				for k := len(id.Parts); k >= 1; k-- {
					prefix := &IdentExpr{Parts: id.Parts[:k]}
					if key, found := groupKeyNames[c.canonicalKey(prefix)]; found {
						// When grouping by the join alias itself (GROUP BY r or an
						// alias rr backed by r), literal JSON arrows on reserved
						// metadata names must read the raw foreign document slot
						// rather than the synthetic storage _id injected onto r.
						if k == 1 && len(id.Parts) == 1 && c.isJoinLookupGroupKey(key) && len(firstLink.Path) > 0 && isReservedJSONMetadataName(firstLink.Path[0]) {
							c.requireJoinRawDocField(firstLink.Path[0])
							c.joinGroupNeedsRawDoc = true
							curExpr = query.Field(c.joinRawDocAlias())
							break
						}
						// Post-group slots hold decoded group values rather than
						// document projector paths, so traverse any remaining
						// identifier suffix strictly before applying JSON arrow
						// segments (so JSON text in an intermediate member is not
						// reparsed as an object during ordinary member access).
						curExpr = query.Field(key.Name)
						if k < len(id.Parts) {
							curExpr = makeJSONExtractKeysStrictExpr(curExpr, id.Parts[k:])
						}
						break
					}
				}
			}
			if curExpr == nil && inPostGroup && len(id.Parts) >= 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[id.Parts[0]] {
				if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
					if len(id.Parts) == 1 && c.isJoinLookupPostGroupExpr(aliased, groupKeyNames) && len(firstLink.Path) > 0 && isReservedJSONMetadataName(firstLink.Path[0]) {
						c.requireJoinRawDocField(firstLink.Path[0])
						c.joinGroupNeedsRawDoc = true
						curExpr = makeJSONExtractKeysExpr(query.Field(c.joinRawDocAlias()), firstLink.Path)
						startLink = 1
					} else {
						curExpr = aliased
						if len(id.Parts) > 1 {
							curExpr = makeJSONExtractKeysStrictExpr(curExpr, id.Parts[1:])
						}
						curExpr = makeJSONExtractKeysExpr(curExpr, firstLink.Path)
						startLink = 1
					}
				}
			}
			if curExpr == nil {
				if len(id.Parts) >= 2 && c.isJoinWholeDocumentIdent(id) {
					if len(firstLink.Path) > 0 {
						c.requireJoinRawDocField(firstLink.Path[0])
					} else {
						c.requireJoinRawDocFull()
					}
					curExpr = makeJSONExtractKeysExpr(query.Field(c.joinRawDocAlias()), firstLink.Path)
					startLink = 1
				} else if c.isPrimaryWholeDocumentIdent(id) {
					fullSegs := make([]string, 0, len(firstLink.Path)+len(links))
					for i := range links {
						fullSegs = append(fullSegs, links[i].Path...)
					}
					if len(fullSegs) > 0 && (c.mustExtractPrimaryJSONPathFromRawDoc(fullSegs) || hasCombinedBracketPathSegment(firstLink.Path)) {
						curExpr = makeJSONExtractKeysExpr(query.Field(query.PrimaryRawDocField), firstLink.Path)
					} else {
						curExpr = query.Field(firstEnc)
						directPrefix = firstEnc
						directEligible = !(inPostGroup && (groupKeyNames != nil || c.aliasToExpr != nil))
					}
					startLink = 1
				} else {
					baseExpr, err := c.lowerExprWithGroup(baseNode, inPostGroup, groupKeyNames)
					if err != nil {
						return nil, err
					}
					if baseExpr.Kind == query.ExprFieldRef && c.joinAlias != "" && baseExpr.Path == c.joinAlias && len(firstLink.Path) > 0 && isReservedJSONMetadataName(firstLink.Path[0]) {
						c.requireJoinRawDocField(firstLink.Path[0])
						curExpr = query.Field(c.joinRawDocAlias())
					} else {
						curExpr = baseExpr
						if baseExpr.Kind == query.ExprFieldRef && !c.isJoinAliasPath(baseExpr.Path) &&
							!c.isUnnestAliasPath(baseExpr.Path) &&
							!(inPostGroup && (groupKeyNames != nil || c.aliasToExpr != nil)) {
							directPrefix = baseExpr.Path
							directEligible = true
						}
					}
				}
			}
		} else {
			baseExpr, err := c.lowerExprWithGroup(baseNode, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			curExpr = baseExpr
		}

		if startLink < len(links) {
			totalSegs := 0
			for i := startLink; i < len(links); i++ {
				totalSegs += len(links[i].Path)
			}
			allKeys := make([]string, 0, totalSegs)
			for i := startLink; i < len(links); i++ {
				allKeys = append(allKeys, links[i].Path...)
			}
			fallback := makeJSONExtractKeysExpr(curExpr, allKeys)
			if directEligible {
				enc := encodeProjectorSegments(allKeys)
				fullPath := enc
				if directPrefix != "" {
					fullPath = directPrefix + "." + enc
				}
				if c.isJoinAliasPath(fullPath) || c.isUnnestAliasPath(fullPath) ||
					(c.joinAlias != "" && (fullPath == c.joinAlias || strings.HasPrefix(c.joinAlias, fullPath+"."))) ||
					(c.unnestAlias != "" && (fullPath == c.unnestAlias || strings.HasPrefix(c.unnestAlias, fullPath+"."))) {
					curExpr = fallback
				} else {
					curExpr = query.Call("COALESCE", query.Field(fullPath), fallback)
				}
			} else {
				curExpr = fallback
			}
		}
		if n.AsText {
			return query.Call("JSON_TEXT", curExpr), nil
		}
		return curExpr, nil

	case *BinaryExpr:
		l, err := c.lowerExprWithGroup(n.Left, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		if quant, arrArg, ok := isQuantifiedArrayFunc(n.Right); ok {
			arrExpr, err := c.lowerExprWithGroup(arrArg, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			var reconciledTarget string
			if pe, ok := arrArg.(*ParamExpr); ok && len(c.quantifiedTargets) > 0 {
				reconciledTarget = c.quantifiedTargets[pe.Index]
			}
			arrExpr, err = lowerQuantifiedArrayParamExprWithTarget(c.catalogCtx, n.Left, arrArg, arrExpr, reconciledTarget, c.exprTypeScope(), c.sessionLookup)
			if err != nil {
				return nil, err
			}
			return lowerQuantifiedArrayCompare(n.Op, quant, l, arrExpr)
		}
		r, err := c.lowerExprWithGroup(n.Right, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		if isComparisonBinaryOp(n.Op) {
			l, r, err = c.normalizeUUIDComparisonOperands(n.Left, n.Right, l, r)
			if err != nil {
				return nil, err
			}
		}
		return lowerSQLBinaryExprChecked(n.Op, n.Left, n.Right, l, r, c.lookupColumnType)

	case *UnaryExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		return &query.Expr{Kind: query.ExprUnary, UnOp: n.Op, Child: ch}, nil

	case *BetweenExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		lo, err := c.lowerExprWithGroup(n.Low, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		hi, err := c.lowerExprWithGroup(n.High, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		chLo, lo, err := c.normalizeUUIDComparisonOperands(n.Child, n.Low, ch, lo)
		if err != nil {
			return nil, err
		}
		chHi, hi, err := c.normalizeUUIDComparisonOperands(n.Child, n.High, ch, hi)
		if err != nil {
			return nil, err
		}
		expr := query.And(lowerSQLBinaryExpr(query.OpGte, n.Child, n.Low, chLo, lo), lowerSQLBinaryExpr(query.OpLte, n.Child, n.High, chHi, hi))
		if n.Negated {
			return query.Not(expr), nil
		}
		return expr, nil

	case *InExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		lhsIsUUID := isUUIDExpr(c.isUUIDColumn, n.Child)
		isUUIDIn := lhsIsUUID
		if !isUUIDIn {
			for _, item := range n.List {
				if isUUIDExpr(c.isUUIDColumn, item) {
					isUUIDIn = true
					break
				}
			}
		}
		if isUUIDIn && !lhsIsUUID {
			ch, err = normalizeUUIDLitExpr(ch)
			if err != nil {
				return nil, err
			}
		}
		var vals []query.Value
		if c.stmt != nil && c.stmt.ephemeralArena != nil {
			vals = c.stmt.ephemeralArena.allocQueryValues(len(n.List))
		} else {
			vals = make([]query.Value, len(n.List))
		}
		for i, item := range n.List {
			v, err := c.evalStaticValue(item)
			if err != nil {
				var stater interface{ SQLState() string }
				if errors.As(err, &stater) {
					return nil, err
				}
				return nil, fmt.Errorf("%w: IN list elements must be literals or parameters: %v", ErrUnsupportedSQL, err)
			}
			if isUUIDIn && !v.IsNullOrMissing() {
				if v.Kind != query.KindString {
					return nil, &SQLStateError{
						Code:    "42883",
						Message: fmt.Sprintf("operator does not exist: uuid = %s", v.Kind),
					}
				}
				norm, ok := query.NormalizeUUID(v.AsString())
				if !ok {
					return nil, &SQLStateError{
						Code:    sqlStateInvalidTextRepr,
						Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
					}
				}
				v = query.StringValue(norm)
			}
			vals[i] = v
		}
		if n.Negated {
			return query.NotIn(ch, vals...), nil
		}
		return query.In(ch, vals...), nil

	case *LikeExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		pv, err := c.evalStaticValue(n.Pattern)
		if err != nil || pv.Kind != query.KindString {
			return nil, fmt.Errorf("%w: LIKE/ILIKE pattern must be a string literal or parameter", ErrUnsupportedSQL)
		}
		qe := &query.Expr{
			Kind:            query.ExprLike,
			Child:           ch,
			Pattern:         pv.AsString(),
			CaseInsensitive: n.CaseInsensitive,
			Negated:         n.Negated,
		}
		return qe, nil

	case *arrayToStringCastExpr:
		var inner *query.Expr
		var err error
		if arr, ok := n.Expr.(*ArrayExpr); ok {
			targetElem, _ := explicitArrayCastElemTarget(n.TargetType)
			inner, err = lowerValidatedArrayExprShapeOnly(arr, targetElem, c.exprTypeScope(), c.params, func(elem Expr) (*query.Expr, error) {
				return c.lowerExprWithGroup(elem, inPostGroup, groupKeyNames)
			})
		} else {
			inner, err = c.lowerExprWithGroup(n.Expr, inPostGroup, groupKeyNames)
		}
		if err != nil {
			return nil, err
		}
		return lowerArrayToStringCast(inner, n.TargetType)

	case *CastExpr:
		var inner *query.Expr
		var err error
		if arr, ok := n.Expr.(*ArrayExpr); ok {
			if targetElem, isArrCast := explicitArrayCastElemTarget(n.TargetType); isArrCast {
				inner, err = lowerValidatedArrayExprShapeOnly(arr, targetElem, c.exprTypeScope(), c.params, func(elem Expr) (*query.Expr, error) {
					return c.lowerExprWithGroup(elem, inPostGroup, groupKeyNames)
				})
			} else {
				inner, err = c.lowerExprWithGroup(n.Expr, inPostGroup, groupKeyNames)
			}
		} else {
			inner, err = c.lowerExprWithGroup(n.Expr, inPostGroup, groupKeyNames)
		}
		if err != nil {
			return nil, err
		}
		return lowerSQLCastExprWithLookupContext(c.catalogCtx, n.Expr, inner, n.TargetType, c.sessionLookup)

	case *ArrayExpr:
		return lowerValidatedArrayExpr(n, c.exprTypeScope(), c.params, func(elem Expr) (*query.Expr, error) {
			return c.lowerExprWithGroup(elem, inPostGroup, groupKeyNames)
		})

	case *SubscriptExpr:
		target, err := c.lowerExprWithGroup(n.Target, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		idx, err := c.lowerExprWithGroup(n.Index, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		if target != nil && target.Kind == query.ExprLiteral && idx != nil && idx.Kind == query.ExprLiteral {
			v, err := query.EvalArraySubscript(target.Lit, idx.Lit)
			if err != nil {
				return nil, err
			}
			return query.Lit(v), nil
		}
		return query.Call("ARRAY_SUBSCRIPT", target, idx), nil

	case *CaseExpr:
		var args []*query.Expr
		var opExpr *query.Expr
		if n.Operand != nil {
			var err error
			opExpr, err = c.lowerExprWithGroup(n.Operand, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
		}
		for _, w := range n.Whens {
			cond, err := c.lowerExprWithGroup(w.Cond, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			if opExpr != nil {
				lhs, rhs, err := c.normalizeUUIDComparisonOperands(n.Operand, w.Cond, opExpr, cond)
				if err != nil {
					return nil, err
				}
				cond = query.Eq(lhs, rhs)
			}
			res, err := c.lowerExprWithGroup(w.Result, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			if isUUIDExpr(c.isUUIDColumn, n) && isUUIDFallbackExpr(w.Result) {
				res, err = normalizeUUIDLitExpr(res)
				if err != nil {
					return nil, err
				}
			}
			args = append(args, cond, res)
		}
		if n.Else != nil {
			el, err := c.lowerExprWithGroup(n.Else, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			if isUUIDExpr(c.isUUIDColumn, n) && isUUIDFallbackExpr(n.Else) {
				el, err = normalizeUUIDLitExpr(el)
				if err != nil {
					return nil, err
				}
			}
			args = append(args, el)
		}
		if err := coerceCaseBranchArgs(c.exprTypeScope(), c.params, n, args); err != nil {
			return nil, err
		}
		return query.Call("CASE", args...), nil

	case *FuncExpr:
		return c.lowerFunc(n, inPostGroup, groupKeyNames)

	default:
		return nil, fmt.Errorf("%w: unsupported expression %T", ErrUnsupportedSQL, e)
	}
}

func (c *selectCompiler) lowerFunc(fn *FuncExpr, inPostGroup bool, groupKeyNames map[string]query.NamedExpr) (*query.Expr, error) {
	switch fn.Name {
	case "BM25_SCORE":
		if len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: BM25_SCORE() takes no arguments", ErrSyntax)
		}
		return query.Field("_score"), nil

	case "VERSION":
		if len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: VERSION() takes no arguments", ErrSyntax)
		}
		return query.Lit(query.StringValue("PostgreSQL 17.0 (TreeDB)")), nil

	case "CURRENT_DATABASE":
		if len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: CURRENT_DATABASE() takes no arguments", ErrSyntax)
		}
		dbName := c.databaseName
		if dbName == "" {
			dbName = "postgres"
		}
		return query.Lit(query.StringValue(dbName)), nil

	case "VECTOR_DISTANCE":
		return c.registerVectorSearch(fn)

	case "ARRAY_TO_STRING":
		var groupKey bool
		if len(fn.Args) > 0 && inPostGroup && len(groupKeyNames) > 0 {
			key, found := groupKeyNames[c.canonicalKey(fn.Args[0])]
			groupKey = found
			if found {
				operand, err := lowerArrayToStringOperand(fn.Args[0], c.lookupArrayToStringColumnType, func(e Expr) (*query.Expr, error) {
					return c.lowerExpr(e, false)
				})
				if err != nil {
					return nil, err
				}
				if operand != nil {
					*key.Expr = *operand
				}
			}
		}
		return lowerArrayToString(fn, groupKey, c.lookupArrayToStringColumnType, func(e Expr) (*query.Expr, error) {
			return c.lowerExprWithGroup(e, inPostGroup, groupKeyNames)
		})

	case "MATCH":
		return nil, fmt.Errorf("%w: MATCH(...) must appear in WHERE", ErrUnsupportedSQL)

	case "JSON_EXTRACT":
		if len(fn.Args) != 2 {
			return nil, fmt.Errorf("%w: JSON_EXTRACT requires 2 arguments", ErrSyntax)
		}
		pv, err := c.evalStaticValue(fn.Args[1])
		if err == nil && pv.Kind == query.KindString {
			path := trimJSONRootPrefix(pv.AsString())
			if id, ok := fn.Args[0].(*IdentExpr); ok && path != "" && !strings.ContainsAny(path, "[]*") && !strings.HasPrefix(path, ".") && !strings.HasSuffix(path, ".") && !strings.Contains(path, "..") {
				segs := strings.Split(path, ".")
				encodedChildPath := encodeProjectorSegments(segs)
				if inPostGroup && groupKeyNames != nil {
					if key, found := groupKeyNames[c.canonicalKey(id)]; found {
						a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
						if err != nil {
							return nil, err
						}
						if len(id.Parts) == 1 && c.isJoinLookupGroupKey(key) {
							if c.joinIsBSON() {
								c.joinNeedsRawBSONDoc = true
								c.joinGroupNeedsRawBSONDoc = true
								return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(c.joinRawBSONDocAlias()), a1), nil
							}
							if isReservedJSONMetadataName(segs[0]) {
								c.requireJoinRawDocField(segs[0])
								c.joinGroupNeedsRawDoc = true
								return query.Call("JSON_EXTRACT", query.Field(c.joinRawDocAlias()), a1), nil
							}
						}
						if c.primaryIsBSON() && c.isPrimaryWholeDocGroupKey(key) {
							c.primaryGroupNeedsRawBSONDoc = true
							return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(c.primaryRawBSONDocAlias()), a1), nil
						}
						a0 := query.Field(key.Name)
						return query.Call("JSON_EXTRACT", a0, a1), nil
					}
				}
				if inPostGroup && len(id.Parts) == 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[id.Parts[0]] {
					if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
						a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
						if err != nil {
							return nil, err
						}
						if c.isJoinLookupPostGroupExpr(aliased, groupKeyNames) {
							if c.joinIsBSON() {
								c.joinNeedsRawBSONDoc = true
								c.joinGroupNeedsRawBSONDoc = true
								return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(c.joinRawBSONDocAlias()), a1), nil
							}
							if isReservedJSONMetadataName(segs[0]) {
								c.requireJoinRawDocField(segs[0])
								c.joinGroupNeedsRawDoc = true
								return query.Call("JSON_EXTRACT", query.Field(c.joinRawDocAlias()), a1), nil
							}
						}
						if c.primaryIsBSON() && c.isPrimaryWholeDocPostGroupExpr(aliased, groupKeyNames) {
							c.primaryGroupNeedsRawBSONDoc = true
							return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(c.primaryRawBSONDocAlias()), a1), nil
						}
						return query.Call("JSON_EXTRACT", aliased, a1), nil
					}
				}
				if c.isPrimaryWholeDocumentIdent(id) {
					if c.primaryIsBSON() || c.mustExtractPrimaryJSONPathFromRawDoc(segs) {
						a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
						if err != nil {
							return nil, err
						}
						return query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), a1), nil
					}
					return query.Field(encodedChildPath), nil
				}
				if c.isJoinWholeDocumentIdent(id) {
					a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
					if err != nil {
						return nil, err
					}
					if c.joinIsBSON() {
						c.joinNeedsRawBSONDoc = true
						return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(c.joinRawBSONDocAlias()), a1), nil
					}
					if isReservedJSONMetadataName(segs[0]) || (len(id.Parts) >= 2 && id.Parts[len(id.Parts)-1] == "_doc") {
						c.requireJoinRawDocField(segs[0])
						return query.Call("JSON_EXTRACT", query.Field(c.joinRawDocAlias()), a1), nil
					}
					return query.Call("JSON_EXTRACT", query.Field(c.joinAlias), a1), nil
				}
				a0, err := c.lowerExprWithGroup(fn.Args[0], inPostGroup, groupKeyNames)
				if err != nil {
					return nil, err
				}
				a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
				if err != nil {
					return nil, err
				}
				if a0.Kind == query.ExprFieldRef && c.joinAlias != "" && a0.Path == c.joinAlias {
					if c.joinIsBSON() {
						c.joinNeedsRawBSONDoc = true
						return query.Call("JSON_EXTRACT_RAW_BSON", query.Field(c.joinRawBSONDocAlias()), a1), nil
					}
					if isReservedJSONMetadataName(segs[0]) {
						c.requireJoinRawDocField(segs[0])
						return query.Call("JSON_EXTRACT", query.Field(c.joinRawDocAlias()), a1), nil
					}
				}
				if a0.Kind == query.ExprFieldRef && !c.isJoinAliasPath(a0.Path) && !c.isUnnestAliasPath(a0.Path) {
					fullProjPath := a0.Path + "." + encodedChildPath
					if !c.isJoinAliasPath(fullProjPath) && !c.isUnnestAliasPath(fullProjPath) {
						return query.Call("COALESCE", query.Field(fullProjPath), query.Call("JSON_EXTRACT", a0, a1)), nil
					}
				}
				return query.Call("JSON_EXTRACT", a0, a1), nil
			}
		}
		var a0 *query.Expr
		useJoinRawBSON := false
		if id, ok := fn.Args[0].(*IdentExpr); ok {
			if inPostGroup && groupKeyNames != nil {
				if key, found := groupKeyNames[c.canonicalKey(id)]; found {
					if len(id.Parts) == 1 && c.isJoinLookupGroupKey(key) {
						if c.joinIsBSON() {
							c.joinNeedsRawBSONDoc = true
							c.joinGroupNeedsRawBSONDoc = true
							a0 = query.Field(c.joinRawBSONDocAlias())
							useJoinRawBSON = true
						} else {
							c.requireJoinRawDocFull()
							c.joinGroupNeedsRawDoc = true
							a0 = query.Field(c.joinRawDocAlias())
						}
					} else if c.primaryIsBSON() && c.isPrimaryWholeDocGroupKey(key) {
						c.primaryGroupNeedsRawBSONDoc = true
						a0 = query.Field(c.primaryRawBSONDocAlias())
						useJoinRawBSON = true
					} else {
						a0 = query.Field(key.Name)
					}
				}
			}
			if a0 == nil && inPostGroup && len(id.Parts) == 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[id.Parts[0]] {
				if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
					if c.isJoinLookupPostGroupExpr(aliased, groupKeyNames) {
						if c.joinIsBSON() {
							c.joinNeedsRawBSONDoc = true
							c.joinGroupNeedsRawBSONDoc = true
							a0 = query.Field(c.joinRawBSONDocAlias())
							useJoinRawBSON = true
						} else {
							c.requireJoinRawDocFull()
							c.joinGroupNeedsRawDoc = true
							a0 = query.Field(c.joinRawDocAlias())
						}
					} else if c.primaryIsBSON() && c.isPrimaryWholeDocPostGroupExpr(aliased, groupKeyNames) {
						c.primaryGroupNeedsRawBSONDoc = true
						a0 = query.Field(c.primaryRawBSONDocAlias())
						useJoinRawBSON = true
					} else {
						a0 = aliased
					}
				}
			}
			if a0 == nil && c.isPrimaryWholeDocumentIdent(id) {
				a0 = query.Field(query.PrimaryRawDocField)
			}
			if a0 == nil && c.isJoinWholeDocumentIdent(id) {
				if c.joinIsBSON() {
					c.joinNeedsRawBSONDoc = true
					a0 = query.Field(c.joinRawBSONDocAlias())
					useJoinRawBSON = true
				} else {
					c.requireJoinRawDocFull()
					a0 = query.Field(c.joinRawDocAlias())
				}
			}
		}
		if a0 == nil {
			var err error
			a0, err = c.lowerExprWithGroup(fn.Args[0], inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
		}
		if a0.Kind == query.ExprFieldRef && c.joinAlias != "" && a0.Path == c.joinAlias {
			if c.joinIsBSON() {
				c.joinNeedsRawBSONDoc = true
				a0 = query.Field(c.joinRawBSONDocAlias())
				useJoinRawBSON = true
			} else {
				c.requireJoinRawDocFull()
				a0 = query.Field(c.joinRawDocAlias())
			}
		}
		a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		if useJoinRawBSON {
			return query.Call("JSON_EXTRACT_RAW_BSON", a0, a1), nil
		}
		return query.Call("JSON_EXTRACT", a0, a1), nil

	case "COUNT", "SUM", "AVG", "MIN", "MAX", "UNIQEXACT":
		if !inPostGroup {
			return nil, fmt.Errorf("%w: aggregate %s() not permitted in this clause", ErrSyntax, fn.Name)
		}
		return c.registerAggregate(fn)

	default:
		args := make([]*query.Expr, len(fn.Args))
		for i, a := range fn.Args {
			qa, err := c.lowerExprWithGroup(a, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			args[i] = qa
		}
		if err := normalizeUUIDFuncArgs(c.isUUIDColumn, fn.Name, fn.Args, args); err != nil {
			return nil, err
		}
		if err := coerceFuncArrayBranchArgs(c.exprTypeScope(), c.params, fn.Name, fn.Args, args); err != nil {
			return nil, err
		}
		if qe, ok, err := lowerPGCatalogFunc(fn, args, c.sessionLookup, c.catalogCtx, c.lookupColumnType, func(id *IdentExpr) bool {
			col := c.lookupRowColumn(id)
			return col != nil && (strings.EqualFold(col.ArrayElementType, "JSON") || strings.EqualFold(col.ArrayElementType, "JSONB"))
		}); ok {
			return qe, err
		}
		return query.Call(fn.Name, args...), nil
	}
}

func lowerArrayToString(fn *FuncExpr, firstArgIsGroupKey bool, lookup arrayToStringColumnLookup, lower func(Expr) (*query.Expr, error)) (*query.Expr, error) {
	args := make([]*query.Expr, len(fn.Args))
	start := 0
	if len(args) != 0 && !firstArgIsGroupKey {
		operand, err := lowerArrayToStringOperand(fn.Args[0], lookup, lower)
		if err != nil {
			return nil, err
		}
		if operand != nil {
			args[0] = operand
			start = 1
		}
	}
	for i := start; i < len(args); i++ {
		arg, err := lower(fn.Args[i])
		if err != nil {
			return nil, err
		}
		args[i] = arg
	}
	if err := validateArrayToStringArgTypes(fn.Args, lookup); err != nil {
		return nil, err
	}
	// The two-argument overload is strict. The three-argument overload still
	// evaluates row-dependent arguments with a constant NULL delimiter.
	if len(args) == 2 && args[1].Kind == query.ExprLiteral && args[1].Lit.IsNullOrMissing() &&
		exprHasIdent(fn.Args[0]) {
		return query.Lit(query.NullValue()), nil
	}
	return query.Call(fn.Name, args...), nil
}

func validateArrayToStringArgTypes(args []Expr, lookup arrayToStringColumnLookup) error {
	if len(args) != 2 && len(args) != 3 {
		return nil
	}
	for i, arg := range args {
		var typ string
		var isArray bool
		switch x := arg.(type) {
		case *CastExpr:
			var err error
			typ, err = normalizeCastTargetType(x.TargetType)
			if err != nil {
				return err
			}
			isArray = strings.HasSuffix(typ, "[]")
		case *IdentExpr:
			if lookup != nil {
				typ, isArray = lookup(x)
			}
		case *LiteralExpr:
			isArray = x.AsPGArray || x.Val.Kind == query.KindArray
			typ = arrayToStringElementType(x, nil)
		case *ArrayExpr:
			isArray = true
		default:
			typ, isArray = arrayToStringIntrinsicArgType(arg)
		}
		if typ == "" && !isArray {
			continue
		}
		if i == 0 && !isArray || i != 0 && (isArray ||
			!isTextOrVarcharNormTarget(typ) && !isFixedCharNormTarget(typ) && typ != "NAME") {
			return &SQLStateError{Code: "42883", Message: "array_to_string requires an array and a text delimiter and null marker"}
		}
	}
	if first, ok := args[0].(*LiteralExpr); ok && !first.AsPGArray && first.Val.IsNullOrMissing() {
		return &SQLStateError{Code: "42804", Message: "could not determine polymorphic array type"}
	}
	return nil
}

// These operators and functions have fixed result types. Leave other
// expression types to the ordinary lowering and evaluation paths.
func arrayToStringIntrinsicArgType(arg Expr) (typ string, isArray bool) {
	switch x := arg.(type) {
	case *UnaryExpr:
		switch x.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull, query.OpExists:
			return "BOOL", false
		}
	case *BinaryExpr:
		if isComparisonBinaryOp(x.Op) || x.Op == query.OpAnd || x.Op == query.OpOr {
			return "BOOL", false
		}
		switch x.Op {
		case query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
			query.OpTextSearchMatch, query.OpJSONBContains, query.OpJSONBContainedBy,
			query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
			return "BOOL", false
		}
	case *JSONPathExpr:
		if x.AsText {
			return "TEXT", false
		}
		return "JSONB", false
	case *FuncExpr:
		switch x.Name {
		case "ARRAY_LENGTH":
			return "INT4", false
		case "ARRAY_TO_STRING":
			return "TEXT", false
		case "ARRAY_FILL":
			return "", true
		}
	case *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr, *InSubqueryExpr, *resolvedInSubqueryExpr, *resolvedExistsExpr:
		return "BOOL", false
	}
	return "", false
}

func lowerArrayToStringOperand(e Expr, lookup arrayToStringColumnLookup, lower func(Expr) (*query.Expr, error)) (*query.Expr, error) {
	prepared, err := prepareArrayToStringOperand(e, lookup)
	if err != nil || prepared == e {
		return nil, err
	}
	return lower(prepared)
}

func lowerArrayToStringCast(input *query.Expr, target string) (*query.Expr, error) {
	if input.Kind == query.ExprLiteral {
		v, err := query.EvalPGArrayToStringCast(input.Lit, target, nil)
		if err != nil {
			return nil, err
		}
		return query.Lit(v), nil
	}
	return query.Call("__PG_ARRAY_TO_STRING_CAST", input, query.Lit(query.StringValue(target))), nil
}

func (c *selectCompiler) registerAggregate(fn *FuncExpr) (*query.Expr, error) {
	canon := c.canonicalKey(fn)
	if existing, ok := c.aggIndex[canon]; ok {
		return query.Field(existing), nil
	}

	var op query.AggOp
	var argExpr *query.Expr
	var err error
	switch fn.Name {
	case "COUNT":
		if fn.Star || (len(fn.Args) == 0 && !fn.Distinct) {
			op = query.AggCountStar
		} else {
			if len(fn.Args) != 1 {
				return nil, fmt.Errorf("%w: COUNT requires 1 argument", ErrSyntax)
			}
			argExpr, err = c.lowerExpr(fn.Args[0], false)
			if err != nil {
				return nil, err
			}
			if fn.Distinct {
				op = query.AggCountDistinct
			} else {
				op = query.AggCount
			}
		}
	case "UNIQEXACT":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: UNIQEXACT requires 1 argument", ErrSyntax)
		}
		op = query.AggCountDistinct
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "SUM":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: SUM requires 1 argument", ErrSyntax)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: SUM(DISTINCT ...) is not supported", ErrUnsupportedSQL)
		}
		op = query.AggSum
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "AVG":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: AVG requires 1 argument", ErrSyntax)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: AVG(DISTINCT ...) is not supported", ErrUnsupportedSQL)
		}
		op = query.AggAvg
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "MIN":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: MIN requires 1 argument", ErrSyntax)
		}
		op = query.AggMin
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "MAX":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: MAX requires 1 argument", ErrSyntax)
		}
		op = query.AggMax
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	}
	if err != nil {
		return nil, err
	}

	aggName := fmt.Sprintf("__agg_%d", len(c.aggs))
	c.aggs = append(c.aggs, query.AggSpec{
		Name: aggName,
		Op:   op,
		Expr: argExpr,
	})
	if c.aggIndex == nil {
		c.aggIndex = make(map[string]string)
	}
	c.aggIndex[canon] = aggName
	return query.Field(aggName), nil
}

func (c *selectCompiler) evalStaticValue(e Expr) (query.Value, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(c.params) {
			return query.Value{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		return c.params[n.Index].Val, nil
	case *CastExpr:
		var v query.Value
		var err error
		if arr, ok := n.Expr.(*ArrayExpr); ok {
			if targetElem, isArrCast := explicitArrayCastElemTarget(n.TargetType); isArrCast {
				v, err = evalValidatedStaticArrayExprShapeOnly(arr, targetElem, c.exprTypeScope(), c.params, c.evalStaticValue)
			} else {
				v, err = c.evalStaticValue(n.Expr)
			}
		} else {
			v, err = c.evalStaticValue(n.Expr)
		}
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValueWithLookupContext(c.catalogCtx, n.Expr, v, n.TargetType, c.sessionLookup)
	case *ArrayExpr:
		return evalValidatedStaticArrayExpr(n, c.exprTypeScope(), c.params, c.evalStaticValue)
	case *SubscriptExpr:
		arr, err := c.evalStaticValue(n.Target)
		if err != nil {
			return query.Value{}, err
		}
		idx, err := c.evalStaticValue(n.Index)
		if err != nil {
			return query.Value{}, err
		}
		return query.EvalArraySubscript(arr, idx)
	case *UnaryExpr:
		v, err := c.evalStaticValue(n.Child)
		if err != nil {
			return query.Value{}, err
		}
		return evalStaticUnaryValue(n.Op, v)
	default:
		return query.Value{}, fmt.Errorf("%w: expected literal or parameter", ErrSyntax)
	}
}

func evalStaticUnaryValue(op query.UnaryOp, v query.Value) (query.Value, error) {
	switch op {
	case query.OpNeg:
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		switch v.Kind {
		case query.KindInt64:
			if v.I64 == math.MinInt64 {
				return query.Uint64Value(uint64(1) << 63), nil
			}
			return query.Int64Value(-v.I64), nil
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return query.Int64Value(-int64(v.U64)), nil
			}
			if v.U64 == uint64(1)<<63 {
				return query.Int64Value(math.MinInt64), nil
			}
			return query.Float64Value(-float64(v.U64)), nil
		case query.KindFloat64:
			return query.Float64Value(-v.F64), nil
		default:
			return query.Value{}, fmt.Errorf("%w: cannot negate value of kind %s", ErrSyntax, v.Kind)
		}
	case query.OpNot:
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		if v.Kind == query.KindBool {
			return query.BoolValue(!v.Bool), nil
		}
		return query.Value{}, fmt.Errorf("%w: NOT requires boolean operand, got %s", ErrSyntax, v.Kind)
	case query.OpBitNot:
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		switch v.Kind {
		case query.KindInt64:
			return query.Int64Value(^v.I64), nil
		case query.KindUint64:
			return query.Uint64Value(^v.U64), nil
		default:
			return query.Value{}, fmt.Errorf("%w: bitwise NOT requires integer operand, got %s", ErrSyntax, v.Kind)
		}
	case query.OpIsNull:
		return query.BoolValue(v.IsNullOrMissing()), nil
	case query.OpIsNotNull:
		return query.BoolValue(!v.IsNullOrMissing()), nil
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported static unary operator", ErrSyntax)
	}
}

const maxSQLCharTypmod = 10485760

// normalizeCastTargetType maps PostgreSQL and SQL cast target type names onto
// canonical TreeDB/query CAST target types while preserving and validating
// type modifiers (VARCHAR(N), CHAR(N), NUMERIC(P,S)).
func normalizeCastTargetType(raw string) (string, error) {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	arrayDims := 0
	for strings.HasSuffix(upper, "[]") {
		upper = strings.TrimSpace(strings.TrimSuffix(upper, "[]"))
		arrayDims++
	}
	if arrayDims > 0 {
		if arrayDims > 32 {
			return "", fmt.Errorf("%w: array cast nesting depth exceeds maximum (32)", ErrSyntax)
		}
		elemNorm, err := normalizeCastTargetType(upper)
		if err != nil {
			return "", err
		}
		return elemNorm + strings.Repeat("[]", arrayDims), nil
	}
	base := upper
	var mods []int
	if lp := strings.IndexByte(upper, '('); lp >= 0 {
		rp := strings.IndexByte(upper[lp+1:], ')')
		if rp < 0 {
			return "", fmt.Errorf("%w: malformed cast target type %q", ErrSyntax, raw)
		}
		rp += lp + 1
		base = strings.TrimSpace(upper[:lp] + upper[rp+1:])
		modStr := strings.TrimSpace(upper[lp+1 : rp])
		for _, part := range strings.Split(modStr, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(part))
			if err != nil {
				return "", fmt.Errorf("%w: invalid type modifier %q in %q", ErrSyntax, part, raw)
			}
			mods = append(mods, n)
		}
	}

	switch base {
	case "_INT2", "_INT4", "_INT8", "_TEXT":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return normalizeCastTargetType(base[1:] + "[]")
	case "INT2", "SMALLINT", "SMALLSERIAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "INT2", nil
	case "INT", "INT4", "INTEGER", "SERIAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "INT4", nil
	case "INT8", "INT64", "BIGINT", "BIGSERIAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "INT64", nil
	case "NUMERIC", "DECIMAL":
		if len(mods) == 0 {
			return "FLOAT64", nil
		}
		if len(mods) > 2 {
			return "", fmt.Errorf("%w: type %s accepts at most 2 modifiers (precision, scale)", ErrSyntax, base)
		}
		prec := mods[0]
		scale := 0
		if len(mods) == 2 {
			scale = mods[1]
		}
		if prec < 1 || prec > 1000 {
			return "", fmt.Errorf("%w: NUMERIC precision %d must be between 1 and 1000", ErrSyntax, prec)
		}
		if scale < 0 || scale > prec {
			return "", fmt.Errorf("%w: NUMERIC scale %d must be between 0 and precision %d", ErrSyntax, scale, prec)
		}
		return fmt.Sprintf("NUMERIC(%d,%d)", prec, scale), nil
	case "FLOAT":
		if len(mods) > 1 {
			return "", fmt.Errorf("%w: type FLOAT accepts at most 1 precision modifier", ErrSyntax)
		}
		if len(mods) == 1 {
			if mods[0] < 1 || mods[0] > 53 {
				return "", fmt.Errorf("%w: FLOAT precision %d must be between 1 and 53", ErrSyntax, mods[0])
			}
			if mods[0] <= 24 {
				return "FLOAT4", nil
			}
		}
		return "FLOAT64", nil
	case "FLOAT4", "REAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "FLOAT4", nil
	case "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "FLOAT64", nil
	case "VARCHAR", "CHARACTER VARYING":
		if len(mods) == 0 {
			return "TEXT", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > maxSQLCharTypmod {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, maxSQLCharTypmod)
		}
		return fmt.Sprintf("VARCHAR(%d)", mods[0]), nil
	case "CHAR", "CHARACTER":
		if len(mods) == 0 {
			return "CHAR(1)", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > maxSQLCharTypmod {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, maxSQLCharTypmod)
		}
		return fmt.Sprintf("CHAR(%d)", mods[0]), nil
	case "BPCHAR":
		if len(mods) == 0 {
			return "TEXT", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > maxSQLCharTypmod {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, maxSQLCharTypmod)
		}
		return fmt.Sprintf("CHAR(%d)", mods[0]), nil
	case "TIME", "TIME WITHOUT TIME ZONE",
		"TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE":
		if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 0 || mods[0] > 6)) {
			return "", fmt.Errorf("%w: precision for type %s must be between 0 and 6", ErrSyntax, base)
		}
		return "TEXT", nil
	case "TEXT", "STRING", "JSON", "JSONB":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "TEXT", nil
	case "DATE":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "DATE", nil
	case "UUID":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "UUID", nil
	case "NAME":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "NAME", nil
	case "TIMETZ", "TIME WITH TIME ZONE":
		if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 0 || mods[0] > 6)) {
			return "", fmt.Errorf("%w: precision for type %s must be between 0 and 6", ErrSyntax, base)
		}
		return "TIMETZ", nil
	case "INET", "CIDR", "MACADDR", "MACADDR8", "MONEY", "REGCLASS", "REGTYPE", "REGPROC", "JSONPATH", "TSVECTOR", "TSQUERY", "REGCONFIG":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return base, nil
	case "BIT":
		if len(mods) == 0 {
			return "BIT(1)", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > 1<<20 {
			return "", fmt.Errorf("%w: length for type BIT must be between 1 and %d", ErrSyntax, 1<<20)
		}
		return fmt.Sprintf("BIT(%d)", mods[0]), nil
	case "VARBIT", "BIT VARYING":
		if len(mods) == 0 {
			return "VARBIT", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > 1<<20 {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, 1<<20)
		}
		return fmt.Sprintf("VARBIT(%d)", mods[0]), nil
	case "INTERVAL":
		if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 0 || mods[0] > 6)) {
			return "", fmt.Errorf("%w: precision for type %s must be between 0 and 6", ErrSyntax, base)
		}
		return "INTERVAL", nil
	case "BYTEA":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "BYTEA", nil
	case "OID":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "OID", nil
	case "BOOL", "BOOLEAN":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "BOOL", nil
	default:
		return "", fmt.Errorf("%w: unsupported cast target type %q", ErrUnsupportedSQL, raw)
	}
}

// evalSQLCastValue evaluates a cast of a scalar query.Value to a normalized
// canonical target type using the shared TreeDB/query cast evaluator.
func evalSQLCastValue(v query.Value, normTarget string) (query.Value, error) {
	return query.EvalCastValue(v, normTarget, nil)
}

func isFixedCharNormTarget(normTarget string) bool {
	return normTarget == "CHAR" || normTarget == "BPCHAR" ||
		strings.HasPrefix(normTarget, "CHAR(") ||
		strings.HasPrefix(normTarget, "BPCHAR(")
}

func isTextOrVarcharNormTarget(normTarget string) bool {
	return normTarget == "TEXT" || normTarget == "VARCHAR" || strings.HasPrefix(normTarget, "VARCHAR(")
}

func isFixedCharCastExpr(e Expr) bool {
	c, ok := e.(*CastExpr)
	if !ok {
		return false
	}
	norm, err := normalizeCastTargetType(c.TargetType)
	if err != nil {
		return false
	}
	return isFixedCharNormTarget(norm)
}

func trimTrailingSpacesValue(v query.Value) query.Value {
	if v.Kind == query.KindString {
		return query.StringValue(strings.TrimRight(v.AsString(), " "))
	}
	return v
}

func trimTrailingSpacesExpr(e *query.Expr) *query.Expr {
	if e != nil && e.Kind == query.ExprLiteral {
		return query.Lit(trimTrailingSpacesValue(e.Lit))
	}
	return query.Call("RTRIM_SPACES", e)
}

func isComparisonBinaryOp(op query.BinaryOp) bool {
	switch op {
	case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte, query.OpIsDistinctFrom, query.OpIsNotDistinctFrom:
		return true
	default:
		return false
	}
}

type sqlColTypeLookup func(id *IdentExpr) (collections.RowColumnType, bool, bool)

type sqlJSONBClass uint8

const (
	sqlJSONBUnknown sqlJSONBClass = iota
	sqlJSONBYes
	sqlJSONBNo
)

func rowSchemaHasJSONBCol(schema *collections.RowSchema, colName string) bool {
	if schema == nil || colName == "" {
		return false
	}
	for _, col := range schema.Columns {
		if col.Name == colName {
			return col.Type == collections.RowColJSON && col.ArrayElementType == ""
		}
	}
	return false
}

func (c *selectCompiler) hasDeclaredColumn(colName string) bool {
	if c == nil || colName == "" {
		return false
	}
	return metaHasDeclaredColumn(c.meta, colName)
}

func (c *selectCompiler) isWholeDocumentIdent(base string) bool {
	if c == nil || base == "" {
		return false
	}
	if c.isForeignPrefix(base) || (c.unnestAlias != "" && base == c.unnestAlias) {
		return false
	}
	if base == "_doc" {
		return true
	}
	if base == "doc" && c.hasDeclaredColumn("doc") {
		return false
	}
	if base == c.primaryAlias || base == c.primaryTable {
		return true
	}
	if base == "doc" {
		return true
	}
	return false
}

func (c *selectCompiler) stripPrimaryParts(parts []string) []string {
	if len(parts) < 2 {
		return parts
	}
	if c.primaryAlias != "" && parts[0] == c.primaryAlias {
		return parts[1:]
	}
	if c.joinAlias != "" && parts[0] == c.joinAlias {
		return parts
	}
	if c.unnestAlias != "" && parts[0] == c.unnestAlias {
		return parts
	}
	if c.primaryTable != "" {
		if parts[0] == c.primaryTable {
			return parts[1:]
		}
		if strings.Contains(c.primaryTable, ".") {
			if len(parts) >= 3 && parts[0]+"."+parts[1] == c.primaryTable {
				return parts[2:]
			}
		} else if len(parts) >= 3 && strings.EqualFold(parts[0], "public") && parts[1] == c.primaryTable {
			return parts[2:]
		}
	}
	return parts
}

func (c *selectCompiler) resolveIdentProjectorPath(id *IdentExpr) string {
	if id == nil || len(id.Parts) == 0 {
		return ""
	}
	// Single-segment helper: declared columns always escape `.` and `\`;
	// undeclared dotted identifiers on schemaless collections (e.g. JSONBench
	// `"commit.collection"`, Parquet `"meta.ts"`, `"user.country"`) intentionally
	// preserve `.` as a nested JSON path separator per TreeDB's SQL contract,
	// while a quoted single segment containing `\` (without `.`) escapes `\`.
	resolveSingle := func(name string, quoted bool) string {
		if mappedPath, ok := resolveDeclaredTypedColumnJSONPath(c.meta, name); ok {
			return mappedPath
		}
		if metaHasDeclaredColumn(c.meta, name) {
			return escapeRowFieldProjectorPath(name)
		}
		if quoted && strings.IndexByte(name, '\\') >= 0 && strings.IndexByte(name, '.') < 0 {
			return escapeRowFieldProjectorPath(name)
		}
		return escapeRowFieldProjectorPathForMeta(c.meta, name)
	}
	// Bare foreign table/alias or unnest alias reference (e.g. SELECT r FROM l JOIN rhs AS r):
	// resolve directly to the join/unnest alias before primary column escaping,
	// without letting an aliased join's physical table name shadow a declared primary column.
	if len(id.Parts) == 1 {
		if c.isBareForeignRef(id.Parts[0]) {
			return c.joinAlias
		}
		if c.unnestAlias != "" && id.Parts[0] == c.unnestAlias {
			return c.unnestAlias
		}
		return resolveSingle(id.Parts[0], len(id.quotedParts) > 0 && id.quotedParts[0])
	}
	// Multi-part identifier: resolve table qualification BEFORE stripping the
	// primary prefix so an explicitly primary-qualified path like l.rhs."a.b"
	// is never reclassified as a foreign reference after stripping "l".
	if fSegs, isForeign := c.matchJoinFieldSegments(id); isForeign {
		return c.joinAlias + "." + encodeProjectorSegments(fSegs)
	}
	if c.unnestAlias != "" && id.Parts[0] == c.unnestAlias {
		return c.stripPrimaryPrefix(id.Path())
	}
	parts := c.stripPrimaryParts(id.Parts)
	if len(parts) == 1 {
		colIdx := len(id.Parts) - 1
		return resolveSingle(parts[0], len(id.quotedParts) > colIdx && id.quotedParts[colIdx])
	}
	return encodeProjectorSegments(parts)
}

func collectExprIdentNames(e Expr, taken map[string]struct{}) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) > 0 {
			taken[n.Path()] = struct{}{}
			for _, p := range n.Parts {
				taken[p] = struct{}{}
			}
		}
	case *JSONPathExpr:
		collectExprIdentNames(n.Target, taken)
	case *BinaryExpr:
		collectExprIdentNames(n.Left, taken)
		collectExprIdentNames(n.Right, taken)
	case *UnaryExpr:
		collectExprIdentNames(n.Child, taken)
	case *InExpr:
		collectExprIdentNames(n.Child, taken)
		for _, item := range n.List {
			collectExprIdentNames(item, taken)
		}
	case *BetweenExpr:
		collectExprIdentNames(n.Child, taken)
		collectExprIdentNames(n.Low, taken)
		collectExprIdentNames(n.High, taken)
	case *LikeExpr:
		collectExprIdentNames(n.Child, taken)
		collectExprIdentNames(n.Pattern, taken)
	case *FuncExpr:
		for _, a := range n.Args {
			collectExprIdentNames(a, taken)
		}
	case *CastExpr:
		collectExprIdentNames(n.Expr, taken)
	case *ArrayExpr:
		for _, el := range n.Elements {
			collectExprIdentNames(el, taken)
		}
	case *SubscriptExpr:
		collectExprIdentNames(n.Target, taken)
		collectExprIdentNames(n.Index, taken)
	case *CaseExpr:
		collectExprIdentNames(n.Operand, taken)
		for _, w := range n.Whens {
			collectExprIdentNames(w.Cond, taken)
			collectExprIdentNames(w.Result, taken)
		}
		collectExprIdentNames(n.Else, taken)
	}
}

func (c *selectCompiler) joinRawDocAlias() string {
	if c.joinRawDocName != "" {
		return c.joinRawDocName
	}
	taken := make(map[string]struct{})
	for _, s := range []string{c.primaryTable, c.primaryAlias, c.joinTable, c.joinAlias, c.unnestAlias} {
		if s != "" {
			taken[s] = struct{}{}
		}
	}
	if c.meta.Options.RowSchema != nil {
		for _, col := range c.meta.Options.RowSchema.Columns {
			taken[col.Name] = struct{}{}
		}
	}
	if c.meta.Options.DeclaredColumns != nil {
		for _, col := range *c.meta.Options.DeclaredColumns {
			taken[col] = struct{}{}
		}
	}
	if c.stmt != nil {
		for _, item := range c.stmt.Select {
			if item.Alias != "" {
				taken[item.Alias] = struct{}{}
			}
			collectExprIdentNames(item.Expr, taken)
		}
		collectExprIdentNames(c.stmt.Where, taken)
		for _, ge := range c.stmt.GroupBy {
			collectExprIdentNames(ge, taken)
		}
		collectExprIdentNames(c.stmt.Having, taken)
		for _, ob := range c.stmt.OrderBy {
			collectExprIdentNames(ob.Expr, taken)
		}
	}
	// Use a NUL-prefixed internal slot name outside the user-addressable SQL
	// identifier and JSON field namespace so a schemaless primary field (e.g.
	// l->>'__join_raw_doc_r') can never be shadowed by the hidden raw-doc slot.
	base := "\x00__join_raw_doc_" + c.joinAlias
	cand := base
	for suffix := 1; ; suffix++ {
		if _, exists := taken[cand]; !exists {
			c.joinRawDocName = cand
			return cand
		}
		cand = fmt.Sprintf("%s_%d", base, suffix)
	}
}

func (c *selectCompiler) isJoinAliasPath(path string) bool {
	if c == nil || c.joinAlias == "" || path == "" {
		return false
	}
	return path == c.joinAlias || strings.HasPrefix(path, c.joinAlias+".")
}

func (c *selectCompiler) isUnnestAliasPath(path string) bool {
	if c == nil || c.unnestAlias == "" || path == "" {
		return false
	}
	return path == c.unnestAlias || strings.HasPrefix(path, c.unnestAlias+".")
}

func (c *selectCompiler) requireJoinRawDocField(field string) {
	c.joinNeedsRawDoc = true
	if field == "" {
		c.joinRawDocFull = true
		return
	}
	if c.joinRawDocFieldsSeen == nil {
		c.joinRawDocFieldsSeen = make(map[string]struct{}, 4)
	}
	if _, exists := c.joinRawDocFieldsSeen[field]; !exists {
		c.joinRawDocFieldsSeen[field] = struct{}{}
		c.joinRawDocFields = append(c.joinRawDocFields, field)
	}
}

func (c *selectCompiler) primaryIsBSON() bool {
	return c != nil && c.col != nil && c.col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatBSON
}

func (c *selectCompiler) joinIsBSON() bool {
	return c != nil && c.joinDocFormat == collections.DocumentFormatBSON
}

func (c *selectCompiler) joinRawBSONDocAlias() string {
	if c.joinRawBSONDocName != "" {
		return c.joinRawBSONDocName
	}
	base := "\x00__join_raw_bson_" + c.joinAlias
	cand := base
	for suffix := 1; ; suffix++ {
		if cand != c.joinRawDocName {
			c.joinRawBSONDocName = cand
			return cand
		}
		cand = fmt.Sprintf("%s_%d", base, suffix)
	}
}

func (c *selectCompiler) requireJoinRawDocFull() {
	c.joinNeedsRawDoc = true
	c.joinRawDocFull = true
}

func (c *selectCompiler) mustExtractPrimaryJSONFromRawDoc(seg string) bool {
	if isReservedJSONMetadataName(seg) || strings.HasPrefix(seg, "\x00") {
		return true
	}
	if c != nil && ((c.joinAlias != "" && seg == c.joinAlias) || (c.unnestAlias != "" && seg == c.unnestAlias)) {
		return true
	}
	return false
}

func (c *selectCompiler) mustExtractPrimaryJSONPathFromRawDoc(segs []string) bool {
	if len(segs) == 0 {
		return false
	}
	if c.mustExtractPrimaryJSONFromRawDoc(segs[0]) {
		return true
	}
	if c == nil || (c.joinAlias == "" && c.unnestAlias == "") {
		return false
	}
	var b strings.Builder
	for i, seg := range segs {
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(seg)
		prefix := b.String()
		if (c.joinAlias != "" && prefix == c.joinAlias) || (c.unnestAlias != "" && prefix == c.unnestAlias) {
			return true
		}
	}
	full := b.String()
	if c.joinAlias != "" && strings.HasPrefix(c.joinAlias, full+".") {
		return true
	}
	if c.unnestAlias != "" && strings.HasPrefix(c.unnestAlias, full+".") {
		return true
	}
	return false
}

func isReservedJSONMetadataName(seg string) bool {
	return seg == "_doc" || seg == "_id" || seg == "_score"
}

func trimJSONRootPrefix(raw string) string {
	if strings.HasPrefix(raw, "$.") {
		return raw[2:]
	}
	return strings.TrimPrefix(raw, "$")
}

func (c *selectCompiler) isPrimaryWholeDocumentIdent(id *IdentExpr) bool {
	if c == nil || id == nil || len(id.Parts) == 0 {
		return false
	}
	if len(id.Parts) == 1 {
		return c.isWholeDocumentIdent(id.Parts[0])
	}
	if len(id.Parts) == 2 && c.primaryTable != "" {
		full := id.Parts[0] + "." + id.Parts[1]
		if !c.isForeignPrefix(id.Parts[0]) && !c.isForeignPrefix(full) &&
			(c.unnestAlias == "" || (id.Parts[0] != c.unnestAlias && full != c.unnestAlias)) {
			if strings.Contains(c.primaryTable, ".") {
				if full == c.primaryTable {
					return true
				}
			} else if strings.EqualFold(id.Parts[0], "public") && id.Parts[1] == c.primaryTable {
				return true
			}
		}
	}
	stripped := c.stripPrimaryParts(id.Parts)
	return len(stripped) < len(id.Parts) && len(stripped) == 1 && stripped[0] == "_doc"
}

func (c *selectCompiler) isJoinWholeDocumentIdent(id *IdentExpr) bool {
	if c == nil || c.joinAlias == "" || id == nil || len(id.Parts) == 0 {
		return false
	}
	if len(id.Parts) == 1 {
		return c.isBareForeignRef(id.Parts[0])
	}
	fSegs, ok := c.matchJoinFieldSegments(id)
	return ok && len(fSegs) == 1 && fSegs[0] == "_doc"
}

func (c *selectCompiler) primaryRawBSONDocAlias() string {
	return "\x00__treedb_primary_raw_bson_doc"
}

func (c *selectCompiler) isPrimaryWholeDocGroupKey(key query.NamedExpr) bool {
	if key.Expr == nil || key.Expr.Kind != query.ExprFieldRef {
		return false
	}
	if c.unnestAlias != "" && key.Expr.Path == c.unnestAlias {
		return false
	}
	return key.Expr.Path == "_doc" || key.Expr.Path == query.PrimaryRawDocField
}

func (c *selectCompiler) isPrimaryWholeDocPostGroupExpr(e *query.Expr, groupKeyNames map[string]query.NamedExpr) bool {
	if e == nil || e.Kind != query.ExprFieldRef {
		return false
	}
	if c.unnestAlias != "" && e.Path == c.unnestAlias {
		return false
	}
	if e.Path == "_doc" || e.Path == query.PrimaryRawDocField {
		return true
	}
	for _, gk := range groupKeyNames {
		if gk.Name == e.Path && c.isPrimaryWholeDocGroupKey(gk) {
			return true
		}
	}
	return false
}

func (c *selectCompiler) isJoinLookupGroupKey(key query.NamedExpr) bool {
	return c.joinAlias != "" && key.Expr != nil && key.Expr.Kind == query.ExprFieldRef && key.Expr.Path == c.joinAlias
}

func (c *selectCompiler) isJoinLookupPostGroupExpr(e *query.Expr, groupKeyNames map[string]query.NamedExpr) bool {
	if c.joinAlias == "" || e == nil || e.Kind != query.ExprFieldRef {
		return false
	}
	if e.Path == c.joinAlias {
		return true
	}
	for _, gk := range groupKeyNames {
		if gk.Name == e.Path && c.isJoinLookupGroupKey(gk) {
			return true
		}
	}
	return false
}

func hasCombinedBracketPathSegment(segs []string) bool {
	for _, seg := range segs {
		open := strings.IndexByte(seg, '[')
		if open > 0 && seg[len(seg)-1] == ']' {
			return true
		}
	}
	return false
}

func makeJSONExtractKeysExpr(target *query.Expr, keys []string) *query.Expr {
	args := make([]*query.Expr, 1+len(keys))
	args[0] = target
	for i, k := range keys {
		args[1+i] = query.Lit(query.StringValue(k))
	}
	return query.Call("JSON_EXTRACT_KEYS", args...)
}

func makeJSONExtractKeysStrictExpr(target *query.Expr, keys []string) *query.Expr {
	args := make([]*query.Expr, 1+len(keys))
	args[0] = target
	for i, k := range keys {
		args[1+i] = query.Lit(query.StringValue(k))
	}
	return query.Call("JSON_EXTRACT_KEYS_STRICT", args...)
}

func makeJSONExtractKeysBaseJSONExpr(target *query.Expr, keys []string) *query.Expr {
	args := make([]*query.Expr, 1+len(keys))
	args[0] = target
	for i, k := range keys {
		args[1+i] = query.Lit(query.StringValue(k))
	}
	return query.Call("JSON_EXTRACT_KEYS_BASE_JSON", args...)
}

func (c *selectCompiler) exprTypeScope() ExprTypeScope {
	return ExprTypeScope{
		LookupIdent: func(id *IdentExpr) (SQLType, bool) {
			if col := c.lookupRowColumn(id); col != nil {
				return TypeFromRowColumn(*col), true
			}
			return SQLType{}, false
		},
		LookupParam: declaredParamLookup(declaredParamTypesFromContext(c.catalogCtx)),
	}
}

func (c *selectCompiler) lookupColumnType(id *IdentExpr) (collections.RowColumnType, bool, bool) {
	if col := c.lookupRowColumn(id); col != nil {
		return col.Type, col.ArrayElementType != "", true
	}
	return "", false, false
}

func (c *selectCompiler) isDecodedJSONIdent(id *IdentExpr) bool {
	if c == nil || id == nil {
		return false
	}
	if len(id.Parts) == 2 && c.isForeignPrefix(id.Parts[0]) {
		return rowSchemaHasJSONBCol(c.joinSchema, id.Parts[1])
	}
	if col := c.lookupRowColumn(id); col != nil {
		return col.Type == collections.RowColJSON && col.ArrayElementType == ""
	}
	if dc := c.meta.Options.DocumentConstraints; dc != nil && len(id.Parts) > 0 {
		stripped := c.stripPrimaryPrefix(id.Path())
		colIdx := 0
		if stripped != id.Path() && len(id.Parts) >= 2 {
			colIdx = 1
		}
		quoted := len(id.quotedParts) > colIdx && id.quotedParts[colIdx]
		field := resolveDocAssignmentColumn(dc, id.Parts[colIdx], quoted)
		if col, _, ok := docConstraintsColumnByName(dc, field); ok {
			return col.Type == collections.RowColJSON && col.ToRowColumnDef().ArrayElementType == ""
		}
	}
	return false
}

func (c *selectCompiler) isUUIDColumn(id *IdentExpr) bool {
	col := c.lookupRowColumn(id)
	return col != nil && col.Type == collections.RowColString && isUUIDDeclaredType(col.DeclaredType)
}

func (c *selectCompiler) normalizeUUIDComparisonOperands(leftAST, rightAST Expr, l, r *query.Expr) (*query.Expr, *query.Expr, error) {
	return normalizeUUIDComparisonOperandsWith(c.isUUIDColumn, leftAST, rightAST, l, r)
}

func isUUIDCastTarget(target string) bool {
	upper := strings.ToUpper(strings.TrimSpace(target))
	return upper == "UUID" || upper == "PG_CATALOG.UUID"
}

func isStringLiteralExpr(e Expr) bool {
	lit, ok := e.(*LiteralExpr)
	return ok && !lit.Val.IsNullOrMissing() && lit.Val.Kind == query.KindString
}

func isUUIDFallbackExpr(e Expr) bool {
	if isStringLiteralExpr(e) {
		return true
	}
	_, ok := e.(*ParamExpr)
	return ok
}

func normalizeUUIDFuncArgs(isUUID func(*IdentExpr) bool, fnName string, astArgs []Expr, args []*query.Expr) error {
	switch strings.ToUpper(strings.TrimSpace(fnName)) {
	case "NULLIF":
		if len(astArgs) == 2 && len(args) == 2 {
			l, r, err := normalizeUUIDComparisonOperandsWith(isUUID, astArgs[0], astArgs[1], args[0], args[1])
			if err != nil {
				return err
			}
			args[0], args[1] = l, r
		}
	case "COALESCE":
		if isUUIDExpr(isUUID, &FuncExpr{Name: "COALESCE", Args: astArgs}) {
			for i := range astArgs {
				if i < len(args) && isUUIDFallbackExpr(astArgs[i]) {
					norm, err := normalizeUUIDLitExpr(args[i])
					if err != nil {
						return err
					}
					args[i] = norm
				}
			}
		}
	}
	return nil
}

func isUUIDExpr(isUUID func(*IdentExpr) bool, e Expr) bool {
	var scope ExprTypeScope
	if isUUID != nil {
		scope.LookupIdent = func(id *IdentExpr) (SQLType, bool) {
			if isUUID(id) {
				return SQLType{Kind: SQLTypeUUID}, true
			}
			return SQLType{}, false
		}
	}
	return InferExprType(e, scope).IsUUID()
}

func normalizeUUIDComparisonOperandsWith(isUUID func(*IdentExpr) bool, leftAST, rightAST Expr, l, r *query.Expr) (*query.Expr, *query.Expr, error) {
	var err error
	if isUUIDExpr(isUUID, leftAST) {
		r, err = normalizeUUIDLitExpr(r)
		if err != nil {
			return nil, nil, err
		}
	}
	if isUUIDExpr(isUUID, rightAST) {
		l, err = normalizeUUIDLitExpr(l)
		if err != nil {
			return nil, nil, err
		}
	}
	return l, r, nil
}

func normalizeUUIDLitExpr(e *query.Expr) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}
	if e.Kind == query.ExprLiteral && !e.Lit.IsNullOrMissing() {
		if e.Lit.Kind != query.KindString {
			return nil, &SQLStateError{
				Code:    "42883",
				Message: fmt.Sprintf("operator does not exist: uuid vs %s", e.Lit.Kind),
			}
		}
		norm, ok := query.NormalizeUUID(e.Lit.AsString())
		if !ok {
			return nil, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", e.Lit.AsString()),
			}
		}
		return &query.Expr{Kind: query.ExprLiteral, Lit: query.StringValue(norm)}, nil
	}
	if e.Kind == query.ExprParamRef {
		return query.Call("__TREEDB_NORMALIZE_UUID", e), nil
	}
	return e, nil
}

func (c *selectCompiler) lookupArrayToStringColumnType(id *IdentExpr) (string, bool) {
	col := c.lookupRowColumn(id)
	if col == nil {
		return "", false
	}
	if col.ArrayElementType != "" {
		return "", true
	}
	if col.Type == collections.RowColJSON {
		return "JSONB", false
	}
	return sqlTypeToArrayToStringElem(TypeFromRowColumn(*col)), false
}

func (c *selectCompiler) lookupRowColumn(id *IdentExpr) *collections.RowColumnDef {
	if c == nil || id == nil {
		return nil
	}
	var schema *collections.RowSchema
	var colName string
	if len(id.Parts) == 2 && c.isForeignPrefix(id.Parts[0]) {
		schema = c.joinSchema
		colName = id.Parts[1]
	} else {
		schema = c.meta.Options.RowSchema
		colName = c.stripPrimaryPrefix(id.Path())
	}
	if schema == nil || colName == "" {
		return nil
	}
	for i := range schema.Columns {
		col := &schema.Columns[i]
		if col.Name == colName {
			return col
		}
	}
	return nil
}

func classifySQLJSONBExpr(e Expr, lookupCol sqlColTypeLookup) sqlJSONBClass {
	if e == nil {
		return sqlJSONBUnknown
	}
	switch n := e.(type) {
	case *CastExpr:
		upper := strings.ToUpper(strings.TrimSpace(n.TargetType))
		if upper == "JSONB" {
			return sqlJSONBYes
		}
		return sqlJSONBNo
	case *ArrayExpr:
		return sqlJSONBNo
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindNull, query.KindMissing, query.KindString:
			return sqlJSONBUnknown
		default:
			return sqlJSONBNo
		}
	case *ParamExpr:
		return sqlJSONBUnknown
	case *JSONPathExpr:
		if n.AsText {
			return sqlJSONBNo
		}
		return sqlJSONBYes
	case *IdentExpr:
		if lookupCol != nil {
			if rowType, isArr, ok := lookupCol(n); ok {
				if rowType == collections.RowColJSON && !isArr {
					return sqlJSONBYes
				}
				return sqlJSONBNo
			}
		}
		return sqlJSONBUnknown
	case *BinaryExpr:
		switch n.Op {
		case query.OpJSONBDeletePath, query.OpJSONBConcat:
			return sqlJSONBYes
		case query.OpConcat:
			if classifySQLJSONBExpr(n.Left, lookupCol) == sqlJSONBYes || classifySQLJSONBExpr(n.Right, lookupCol) == sqlJSONBYes {
				return sqlJSONBYes
			}
			return sqlJSONBNo
		default:
			return sqlJSONBNo
		}
	case *UnaryExpr, *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr:
		return sqlJSONBNo
	case *CaseExpr:
		hasYes := false
		for _, w := range n.Whens {
			c := classifySQLJSONBExpr(w.Result, lookupCol)
			if c == sqlJSONBYes {
				hasYes = true
			} else if c == sqlJSONBNo {
				return sqlJSONBNo
			}
		}
		if n.Else != nil {
			c := classifySQLJSONBExpr(n.Else, lookupCol)
			if c == sqlJSONBYes {
				hasYes = true
			} else if c == sqlJSONBNo {
				return sqlJSONBNo
			}
		}
		if hasYes {
			return sqlJSONBYes
		}
		return sqlJSONBUnknown
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "TO_JSONB", "JSONB_BUILD_OBJECT", "PG_CATALOG.JSONB_BUILD_OBJECT", "JSONB_BUILD_ARRAY", "JSONB_OBJECT",
			"JSONB_SET", "JSONB_SET_LAX", "JSONB_INSERT", "JSONB_STRIP_NULLS",
			"JSONB_PATH_QUERY_FIRST", "JSONB_PATH_QUERY_FIRST_TZ",
			"JSONB_PATH_QUERY_ARRAY", "JSONB_PATH_QUERY_ARRAY_TZ",
			"JSONB_AGG", "JSONB_OBJECT_AGG", "JSON_QUERY", "JSON_OBJECT", "JSON_ARRAY":
			return sqlJSONBYes
		case "COALESCE", "NULLIF":
			hasYes := false
			for _, a := range n.Args {
				c := classifySQLJSONBExpr(a, lookupCol)
				if c == sqlJSONBYes {
					hasYes = true
				} else if c == sqlJSONBNo {
					return sqlJSONBNo
				}
			}
			if hasYes {
				return sqlJSONBYes
			}
			return sqlJSONBUnknown
		case "INT4RANGE", "INT8RANGE", "NUMRANGE", "TSRANGE", "TSTZRANGE", "DATERANGE",
			"INT4MULTIRANGE", "INT8MULTIRANGE", "NUMMULTIRANGE", "TSMULTIRANGE", "TSTZMULTIRANGE", "DATEMULTIRANGE",
			"POINT", "BOX", "CIRCLE", "POLYGON", "PATH", "LSEG", "LINE",
			"STRING_TO_ARRAY", "ARRAY_AGG", "ARRAY_CAT", "ARRAY_APPEND", "ARRAY_PREPEND", "ARRAY_REMOVE", "ARRAY_REPLACE":
			return sqlJSONBNo
		default:
			return sqlJSONBUnknown
		}
	default:
		return sqlJSONBUnknown
	}
}

func lowerSQLBinaryExprChecked(op query.BinaryOp, leftAST, rightAST Expr, l, r *query.Expr, lookupCol sqlColTypeLookup) (*query.Expr, error) {
	switch op {
	case query.OpJSONBContains, query.OpJSONBContainedBy:
		lc := classifySQLJSONBExpr(leftAST, lookupCol)
		rc := classifySQLJSONBExpr(rightAST, lookupCol)
		if lc == sqlJSONBNo || rc == sqlJSONBNo {
			return nil, fmt.Errorf("%w: %s operator is only supported for JSONB operands", ErrUnsupportedSQL, op)
		}
		if lc == sqlJSONBUnknown && rc == sqlJSONBUnknown {
			_, lLit := leftAST.(*LiteralExpr)
			_, rLit := rightAST.(*LiteralExpr)
			if lLit && rLit {
				return nil, fmt.Errorf("%w: %s operator requires JSONB operands", ErrUnsupportedSQL, op)
			}
		}
	case query.OpConcat:
		if classifySQLJSONBExpr(leftAST, lookupCol) == sqlJSONBYes || classifySQLJSONBExpr(rightAST, lookupCol) == sqlJSONBYes {
			op = query.OpJSONBConcat
		}
	}
	return lowerSQLBinaryExpr(op, leftAST, rightAST, l, r), nil
}

func lowerSQLBinaryExpr(op query.BinaryOp, leftAST, rightAST Expr, l, r *query.Expr) *query.Expr {
	if isComparisonBinaryOp(op) && isFixedCharCastExpr(leftAST) && isFixedCharCastExpr(rightAST) {
		l = trimTrailingSpacesExpr(l)
		r = trimTrailingSpacesExpr(r)
	} else if op == query.OpConcat {
		if isFixedCharCastExpr(leftAST) {
			l = trimTrailingSpacesExpr(l)
		}
		if isFixedCharCastExpr(rightAST) {
			r = trimTrailingSpacesExpr(r)
		}
	} else if op == query.OpTextSearchMatch {
		if isExplicitTextFTSOperand(leftAST) {
			l = query.Call("TO_TSVECTOR", l)
		}
		if isExplicitTextFTSOperand(rightAST) {
			r = query.Call("PLAINTO_TSQUERY", r)
		}
	}
	return query.Bin(op, l, r)
}

func evalSQLCastExprValue(innerAST Expr, v query.Value, targetType string) (query.Value, error) {
	normTarget, err := normalizeCastTargetType(targetType)
	if err != nil {
		return query.Value{}, err
	}
	if isFixedCharCastExpr(innerAST) && isTextOrVarcharNormTarget(normTarget) {
		v = trimTrailingSpacesValue(v)
	}
	return evalSQLCastValue(v, normTarget)
}

// lowerSQLCastExpr lowers a SQL CastExpr to a TreeDB/query expression. Static
// literal operands are folded eagerly using PostgreSQL cast semantics so both
// FROM-less and FROM-backed queries evaluate identically and reject invalid
// literal casts such as `bool 'test'`. When casting a fixed-length CHAR
// expression to TEXT or VARCHAR, trailing pad spaces are stripped first to
// match PostgreSQL bpchar->text/varchar conversion semantics.
func lowerSQLCastExpr(innerAST Expr, inner *query.Expr, targetType string) (*query.Expr, error) {
	normTarget, err := normalizeCastTargetType(targetType)
	if err != nil {
		return nil, err
	}
	if isFixedCharCastExpr(innerAST) && isTextOrVarcharNormTarget(normTarget) {
		inner = trimTrailingSpacesExpr(inner)
	}
	if inner != nil && inner.Kind == query.ExprLiteral {
		v, err := evalSQLCastValue(inner.Lit, normTarget)
		if err != nil {
			return nil, err
		}
		return query.Lit(v), nil
	}
	return query.Call("CAST", inner, query.Lit(query.StringValue(normTarget))), nil
}

func (c *selectCompiler) evalIntParam(e Expr, clause string) (int, error) {
	v, err := c.evalStaticValue(e)
	if err != nil {
		return 0, fmt.Errorf("%w: %s requires integer literal or parameter", ErrSyntax, clause)
	}
	if v.Kind != query.KindInt64 || v.I64 < 0 {
		return 0, fmt.Errorf("%w: %s must be a non-negative integer", ErrSyntax, clause)
	}
	return int(v.I64), nil
}

func (c *selectCompiler) evalVectorArg(e Expr) ([]float32, error) {
	if p, ok := e.(*ParamExpr); ok {
		if p.Index < 0 || p.Index >= len(c.params) {
			return nil, fmt.Errorf("%w: vector parameter index %d out of range", ErrSyntax, p.Index+1)
		}
		pv := c.params[p.Index]
		if pv.IsVec {
			return pv.Vec, nil
		}
		if pv.Val.Kind == query.KindString {
			return parseFloat32VectorJSON(pv.Val.AsString())
		}
		if pv.Val.Kind == query.KindBytes {
			return parseFloat32VectorJSON(string(pv.Val.Bytes))
		}
		return nil, fmt.Errorf("%w: VECTOR_DISTANCE parameter must be []float32 or JSON float array", ErrSyntax)
	}
	if lit, ok := e.(*LiteralExpr); ok && lit.Val.Kind == query.KindString {
		return parseFloat32VectorJSON(lit.Val.AsString())
	}
	return nil, fmt.Errorf("%w: VECTOR_DISTANCE query vector must be a []float32 parameter or JSON array string", ErrSyntax)
}

func parseFloat32VectorJSON(s string) ([]float32, error) {
	var raw []*float32
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, fmt.Errorf("%w: invalid vector JSON: %v", ErrSyntax, err)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: query vector must be non-empty", ErrSyntax)
	}
	vec := make([]float32, len(raw))
	for i, elem := range raw {
		if elem == nil {
			return nil, fmt.Errorf("%w: invalid vector JSON: null element at index %d", ErrSyntax, i)
		}
		f := float64(*elem)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%w: invalid vector JSON: non-finite element at index %d", ErrSyntax, i)
		}
		vec[i] = *elem
	}
	return vec, nil
}

func (c *selectCompiler) extractIdentOrString(e Expr) (string, error) {
	switch n := e.(type) {
	case *IdentExpr:
		return n.Path(), nil
	case *LiteralExpr:
		if n.Val.Kind == query.KindString {
			return n.Val.AsString(), nil
		}
	}
	return "", fmt.Errorf("expected identifier or string literal")
}

func containsAggregate(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		switch n.Name {
		case "COUNT", "SUM", "AVG", "MIN", "MAX", "UNIQEXACT",
			"ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG",
			"PERCENTILE_CONT", "PERCENTILE_DISC":
			return true
		}
		for _, a := range n.Args {
			if containsAggregate(a) {
				return true
			}
		}
	case *BinaryExpr:
		return containsAggregate(n.Left) || containsAggregate(n.Right)
	case *UnaryExpr:
		return containsAggregate(n.Child)
	case *BetweenExpr:
		return containsAggregate(n.Child) || containsAggregate(n.Low) || containsAggregate(n.High)
	case *InExpr:
		return containsAggregate(n.Child)
	case *LikeExpr:
		return containsAggregate(n.Child)
	case *JSONPathExpr:
		return containsAggregate(n.Target)
	case *CastExpr:
		return containsAggregate(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if containsAggregate(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return containsAggregate(n.Target) || containsAggregate(n.Index)
	case *CaseExpr:
		if containsAggregate(n.Operand) || containsAggregate(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if containsAggregate(w.Cond) || containsAggregate(w.Result) {
				return true
			}
		}
	}
	return false
}

func defaultExprName(e Expr, fallback string) string {
	switch n := e.(type) {
	case *IdentExpr:
		return n.Path()
	case *JSONPathExpr:
		return strings.Join(n.Path, ".")
	case *FuncExpr:
		if n.Star {
			return strings.ToLower(n.Name) + "(*)"
		}
		return strings.ToLower(n.Name)
	default:
		return fallback
	}
}

func (c *selectCompiler) exprReferencesAlias(e Expr, alias string) bool {
	if e == nil || alias == "" {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return len(n.Parts) > 0 && n.Parts[0] == alias
	case *JSONPathExpr:
		return c.exprReferencesAlias(n.Target, alias)
	case *BinaryExpr:
		return c.exprReferencesAlias(n.Left, alias) || c.exprReferencesAlias(n.Right, alias)
	case *UnaryExpr:
		return c.exprReferencesAlias(n.Child, alias)
	case *InExpr:
		if c.exprReferencesAlias(n.Child, alias) {
			return true
		}
		for _, item := range n.List {
			if c.exprReferencesAlias(item, alias) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return c.exprReferencesAlias(n.Child, alias) || c.exprReferencesAlias(n.Low, alias) || c.exprReferencesAlias(n.High, alias)
	case *LikeExpr:
		return c.exprReferencesAlias(n.Child, alias) || c.exprReferencesAlias(n.Pattern, alias)
	case *FuncExpr:
		for _, a := range n.Args {
			if c.exprReferencesAlias(a, alias) {
				return true
			}
		}
		return false
	case *CastExpr:
		return c.exprReferencesAlias(n.Expr, alias)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if c.exprReferencesAlias(elem, alias) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return c.exprReferencesAlias(n.Target, alias) || c.exprReferencesAlias(n.Index, alias)
	case *CaseExpr:
		if c.exprReferencesAlias(n.Operand, alias) || c.exprReferencesAlias(n.Else, alias) {
			return true
		}
		for _, w := range n.Whens {
			if c.exprReferencesAlias(w.Cond, alias) || c.exprReferencesAlias(w.Result, alias) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (c *selectCompiler) isForeignPrefix(name string) bool {
	if name == "" {
		return false
	}
	if c.joinAlias != "" && name == c.joinAlias {
		return true
	}
	if c.primaryAlias != "" && name == c.primaryAlias {
		return false
	}
	return c.joinTable != "" && name == c.joinTable
}

func (c *selectCompiler) resolveUnnestBinding() (isJoin bool, fieldParts []string, hasExplicitParts bool) {
	if c.stmt == nil || c.stmt.Unnest == nil {
		return false, nil, false
	}
	if id := c.stmt.Unnest.PathIdent; id != nil && len(id.Parts) > 0 {
		if len(id.Parts) >= 2 {
			if primParts, ok := splitPrimarySourceQualifier(id, c.primaryAlias, c.primaryTable, c.joinAlias, c.unnestAlias); ok {
				return false, primParts, true
			}
			if c.stmt.Join != nil {
				if joinParts, ok := splitPrimarySourceQualifier(id, c.joinAlias, c.stmt.Join.Table, c.primaryAlias, c.unnestAlias); ok {
					if c.joinAlias != "" && id.Parts[0] != c.joinAlias && metaHasDeclaredColumn(c.meta, id.Parts[0]) {
						return false, id.Parts, true
					}
					return true, joinParts, true
				}
			}
		}
		return false, id.Parts, true
	}
	uPath := c.stmt.Unnest.Path
	if c.stmt.Join != nil {
		if dot := strings.IndexByte(uPath, '.'); dot >= 0 {
			first := uPath[:dot]
			if first != c.primaryAlias && first != c.primaryTable &&
				((c.joinAlias != "" && first == c.joinAlias) || (c.joinAlias == "" && c.joinTable != "" && first == c.joinTable)) {
				return true, []string{uPath[dot+1:]}, false
			}
		}
	}
	stripped := c.stripPrimaryPrefix(uPath)
	if stripped == "" {
		return false, nil, false
	}
	return false, []string{stripped}, false
}

func (c *selectCompiler) isBareForeignRef(name string) bool {
	if name == "" {
		return false
	}
	if c.joinAlias != "" && name == c.joinAlias {
		return true
	}
	if metaHasDeclaredColumn(c.meta, name) {
		return false
	}
	return c.isForeignPrefix(name)
}

func (c *selectCompiler) exprReferencesForeign(e Expr) bool {
	if e == nil || (c.joinAlias == "" && c.joinTable == "") {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) == 0 {
			return false
		}
		if len(n.Parts) == 1 {
			return c.isBareForeignRef(n.Parts[0])
		}
		_, isForeign := c.matchJoinFieldSegments(n)
		return isForeign
	case *JSONPathExpr:
		return c.exprReferencesForeign(n.Target)
	case *BinaryExpr:
		return c.exprReferencesForeign(n.Left) || c.exprReferencesForeign(n.Right)
	case *UnaryExpr:
		return c.exprReferencesForeign(n.Child)
	case *InExpr:
		if c.exprReferencesForeign(n.Child) {
			return true
		}
		for _, item := range n.List {
			if c.exprReferencesForeign(item) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return c.exprReferencesForeign(n.Child) || c.exprReferencesForeign(n.Low) || c.exprReferencesForeign(n.High)
	case *LikeExpr:
		return c.exprReferencesForeign(n.Child) || c.exprReferencesForeign(n.Pattern)
	case *FuncExpr:
		for _, a := range n.Args {
			if c.exprReferencesForeign(a) {
				return true
			}
		}
		return false
	case *CastExpr:
		return c.exprReferencesForeign(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if c.exprReferencesForeign(elem) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return c.exprReferencesForeign(n.Target) || c.exprReferencesForeign(n.Index)
	case *CaseExpr:
		if c.exprReferencesForeign(n.Operand) || c.exprReferencesForeign(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if c.exprReferencesForeign(w.Cond) || c.exprReferencesForeign(w.Result) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (c *selectCompiler) collectForeignFields(e Expr) {
	if e == nil || (c.joinAlias == "" && c.joinTable == "") {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		if fParts, ok := c.matchJoinFieldSegments(n); ok {
			c.recordJoinFieldSegments(fParts)
		} else if len(n.Parts) == 1 && c.isBareForeignRef(n.Parts[0]) {
			c.joinNeedsFullObj = true
		}
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok {
			if fParts, ok := c.matchJoinFieldSegments(id); ok {
				c.recordJoinFieldSegments(fParts)
				parts := make([]string, 0, len(fParts)+len(n.Path))
				parts = append(parts, fParts...)
				parts = append(parts, n.Path...)
				if len(parts) == 0 {
					c.joinNeedsFullObj = true
				} else {
					c.recordJoinFieldSegments(parts)
				}
				return
			}
			if len(id.Parts) == 1 && c.isBareForeignRef(id.Parts[0]) {
				if len(n.Path) == 0 {
					c.joinNeedsFullObj = true
				} else {
					c.recordJoinFieldSegments(n.Path)
				}
				return
			}
		}
		c.collectForeignFields(n.Target)
	case *BinaryExpr:
		c.collectForeignFields(n.Left)
		c.collectForeignFields(n.Right)
	case *UnaryExpr:
		c.collectForeignFields(n.Child)
	case *InExpr:
		c.collectForeignFields(n.Child)
		for _, item := range n.List {
			c.collectForeignFields(item)
		}
	case *BetweenExpr:
		c.collectForeignFields(n.Child)
		c.collectForeignFields(n.Low)
		c.collectForeignFields(n.High)
	case *LikeExpr:
		c.collectForeignFields(n.Child)
		c.collectForeignFields(n.Pattern)
	case *FuncExpr:
		for _, a := range n.Args {
			c.collectForeignFields(a)
		}
	case *CastExpr:
		c.collectForeignFields(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			c.collectForeignFields(elem)
		}
	case *SubscriptExpr:
		c.collectForeignFields(n.Target)
		c.collectForeignFields(n.Index)
	case *CaseExpr:
		c.collectForeignFields(n.Operand)
		for _, w := range n.Whens {
			c.collectForeignFields(w.Cond)
			c.collectForeignFields(w.Result)
		}
		c.collectForeignFields(n.Else)
	}
}

func encodeCanonicalIdentSegments(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	if len(parts) == 1 {
		return fmt.Sprintf("%d:%s", len(parts[0]), parts[0])
	}
	var b strings.Builder
	for i, p := range parts {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%d:%s", len(p), p)
	}
	return b.String()
}

func (c *selectCompiler) canonicalIdentKey(id *IdentExpr) string {
	if id == nil || len(id.Parts) == 0 {
		return ""
	}
	if fParts, ok := c.matchJoinFieldSegments(id); ok {
		segs := make([]string, 0, len(fParts)+1)
		segs = append(segs, c.joinAlias)
		segs = append(segs, fParts...)
		return "join:" + encodeCanonicalIdentSegments(segs)
	}
	if len(id.Parts) == 1 && c.isBareForeignRef(id.Parts[0]) {
		return "join:" + encodeCanonicalIdentSegments([]string{c.joinAlias})
	}
	if c.unnestAlias != "" && id.Parts[0] == c.unnestAlias && !c.matchesPrimaryQualifier(id.Parts) {
		return "unnest:" + encodeCanonicalIdentSegments(id.Parts)
	}
	return "primary:" + c.resolveIdentProjectorPath(id)
}

func (c *selectCompiler) canonicalKey(e Expr) string {
	return exprCanonicalKeyWith(e, c.canonicalIdentKey)
}

func exprCanonicalKey(e Expr) string {
	return exprCanonicalKeyWith(e, nil)
}

func exprCanonicalKeyWith(e Expr, normIdent func(*IdentExpr) string) string {
	if e == nil {
		return "nil"
	}
	switch n := e.(type) {
	case *IdentExpr:
		var p string
		if normIdent != nil {
			p = normIdent(n)
		} else {
			p = encodeCanonicalIdentSegments(n.Parts)
		}
		return fmt.Sprintf("id:%d:%s", len(p), p)
	case *LiteralExpr:
		return "lit:" + canonicalQueryValueKey(n.Val)
	case *ParamExpr:
		return fmt.Sprintf("param:%d", n.Index)
	case *JSONPathExpr:
		jp := encodeCanonicalIdentSegments(n.Path)
		return fmt.Sprintf("jp:%v:%s:%d:%s", n.AsText, exprCanonicalKeyWith(n.Target, normIdent), len(jp), jp)
	case *BinaryExpr:
		return fmt.Sprintf("bin:%d(%s,%s)", n.Op, exprCanonicalKeyWith(n.Left, normIdent), exprCanonicalKeyWith(n.Right, normIdent))
	case *UnaryExpr:
		return fmt.Sprintf("un:%d(%s)", n.Op, exprCanonicalKeyWith(n.Child, normIdent))
	case *InExpr:
		var b strings.Builder
		fmt.Fprintf(&b, "in:%v(%s:[", n.Negated, exprCanonicalKeyWith(n.Child, normIdent))
		for i, item := range n.List {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(item, normIdent))
		}
		b.WriteString("])")
		return b.String()
	case *BetweenExpr:
		return fmt.Sprintf("between:%v(%s,%s,%s)", n.Negated, exprCanonicalKeyWith(n.Child, normIdent), exprCanonicalKeyWith(n.Low, normIdent), exprCanonicalKeyWith(n.High, normIdent))
	case *LikeExpr:
		return fmt.Sprintf("like:%v:%v(%s,%s)", n.Negated, n.CaseInsensitive, exprCanonicalKeyWith(n.Child, normIdent), exprCanonicalKeyWith(n.Pattern, normIdent))
	case *FuncExpr:
		var b strings.Builder
		b.WriteString("fn:")
		b.WriteString(n.Name)
		if n.Distinct {
			b.WriteString(":D")
		}
		if n.Star {
			b.WriteString(":*")
		}
		b.WriteByte('(')
		for i, a := range n.Args {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(a, normIdent))
		}
		b.WriteByte(')')
		if len(n.OrderBy) > 0 {
			b.WriteString(":OB[")
			for i, ob := range n.OrderBy {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "%s:%v:%v:%v", exprCanonicalKeyWith(ob.Expr, normIdent), ob.Desc, ob.HasNullsOrder, ob.NullsLast)
			}
			b.WriteByte(']')
		}
		if len(n.WithinGroup) > 0 {
			b.WriteString(":WG[")
			for i, ob := range n.WithinGroup {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "%s:%v:%v:%v", exprCanonicalKeyWith(ob.Expr, normIdent), ob.Desc, ob.HasNullsOrder, ob.NullsLast)
			}
			b.WriteByte(']')
		}
		return b.String()
	case *CastExpr:
		return "cast:" + n.TargetType + "(" + exprCanonicalKeyWith(n.Expr, normIdent) + ")"
	case *ArrayExpr:
		var b strings.Builder
		b.WriteString("arr[")
		for i, elem := range n.Elements {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(elem, normIdent))
		}
		b.WriteByte(']')
		return b.String()
	case *SubscriptExpr:
		return "sub(" + exprCanonicalKeyWith(n.Target, normIdent) + "[" + exprCanonicalKeyWith(n.Index, normIdent) + "])"
	case *CaseExpr:
		var b strings.Builder
		b.WriteString("case(")
		b.WriteString(exprCanonicalKeyWith(n.Operand, normIdent))
		for _, w := range n.Whens {
			b.WriteString("|when:")
			b.WriteString(exprCanonicalKeyWith(w.Cond, normIdent))
			b.WriteString("=>")
			b.WriteString(exprCanonicalKeyWith(w.Result, normIdent))
		}
		b.WriteString("|else:")
		b.WriteString(exprCanonicalKeyWith(n.Else, normIdent))
		b.WriteByte(')')
		return b.String()
	case *resolvedInSubqueryExpr:
		var b strings.Builder
		if n.Int64Domain != nil {
			fmt.Fprintf(&b, "res_in_dom:%v:%v(%s:[%d:%d:%d:%x])", n.Negated, n.HasNull, exprCanonicalKeyWith(n.Child, normIdent), n.Int64Domain.MinKey(), n.Int64Domain.MaxKey(), n.Int64Domain.Len(), n.Int64Domain.Hash64())
			return b.String()
		}
		valKeys := make([]string, len(n.Values))
		for i, v := range n.Values {
			valKeys[i] = canonicalQueryValueKey(v)
		}
		sort.Strings(valKeys)
		fmt.Fprintf(&b, "res_in:%v:%v(%s:[", n.Negated, n.HasNull, exprCanonicalKeyWith(n.Child, normIdent))
		for i, vk := range valKeys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(vk)
		}
		b.WriteString("])")
		return b.String()
	case *resolvedExistsExpr:
		var b strings.Builder
		if n.Int64Domain != nil {
			fmt.Fprintf(&b, "res_ex_dom:%v(", n.Negated)
			for i, oe := range n.OuterExprs {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(exprCanonicalKeyWith(oe, normIdent))
			}
			fmt.Fprintf(&b, ":[%d:%d:%d:%x:", n.Int64Domain.MinKey(), n.Int64Domain.MaxKey(), n.Int64Domain.Len(), n.Int64Domain.Hash64())
			first := true
			n.Int64Domain.ForEach(func(k int64) bool {
				if !first {
					b.WriteByte(',')
				}
				first = false
				fmt.Fprintf(&b, "%d", k)
				return true
			})
			b.WriteString("])")
			return b.String()
		}
		var tupleKeys []string
		for _, bucket := range n.KeySet {
			for _, tup := range bucket {
				var tb strings.Builder
				for i, v := range tup {
					if i > 0 {
						tb.WriteByte('|')
					}
					tb.WriteString(canonicalQueryValueKey(v))
				}
				tupleKeys = append(tupleKeys, tb.String())
			}
		}
		sort.Strings(tupleKeys)
		fmt.Fprintf(&b, "res_ex:%v(", n.Negated)
		for i, oe := range n.OuterExprs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(oe, normIdent))
			if i < len(n.EqTrimFixedChar) && n.EqTrimFixedChar[i] {
				b.WriteString(":fc")
			}
		}
		if len(n.CmpOps) > 0 {
			b.WriteString(";cmp:")
			for i, op := range n.CmpOps {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "%d", op)
				if i < len(n.CmpTrimFixedChar) && n.CmpTrimFixedChar[i] {
					b.WriteString(":fc")
				}
			}
			b.WriteByte('(')
			for i, oe := range n.CmpOuterExprs {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(exprCanonicalKeyWith(oe, normIdent))
			}
			b.WriteString("):[")
			var cmpKeys []string
			for _, bucket := range n.CmpEntries {
				for _, entry := range bucket {
					var eb strings.Builder
					for i, kv := range entry.key {
						if i > 0 {
							eb.WriteByte('|')
						}
						eb.WriteString(canonicalQueryValueKey(kv))
					}
					eb.WriteString("=>")
					if len(entry.tuples) == 0 && len(n.CmpOps) == 1 {
						eb.WriteString(canonicalQueryValueKey(entry.minVal))
						eb.WriteByte('/')
						eb.WriteString(canonicalQueryValueKey(entry.maxVal))
					} else {
						tks := make([]string, len(entry.tuples))
						for ti, ct := range entry.tuples {
							var tb strings.Builder
							for j, cv := range ct {
								if j > 0 {
									tb.WriteByte('|')
								}
								tb.WriteString(canonicalQueryValueKey(cv))
							}
							tks[ti] = tb.String()
						}
						sort.Strings(tks)
						for ti, tk := range tks {
							if ti > 0 {
								eb.WriteByte(';')
							}
							eb.WriteString(tk)
						}
					}
					cmpKeys = append(cmpKeys, eb.String())
				}
			}
			sort.Strings(cmpKeys)
			for i, ck := range cmpKeys {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(ck)
			}
			b.WriteString("])")
			return b.String()
		}
		b.WriteString(":[")
		for i, tk := range tupleKeys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(tk)
		}
		b.WriteString("])")
		return b.String()
	case *resolvedScalarAggSubqueryExpr:
		var entryKeys []string
		if n.Int64Map != nil {
			entryKeys = make([]string, 0, len(n.Int64Map))
			for k, v := range n.Int64Map {
				entryKeys = append(entryKeys, canonicalQueryValueKey(query.Int64Value(k))+"=>"+canonicalQueryValueKey(v))
			}
		} else if n.ValMap != nil {
			for _, bucket := range n.ValMap {
				for _, entry := range bucket {
					var eb strings.Builder
					for i, kv := range entry.key {
						if i > 0 {
							eb.WriteByte('|')
						}
						eb.WriteString(canonicalQueryValueKey(kv))
					}
					eb.WriteString("=>")
					eb.WriteString(canonicalQueryValueKey(entry.val))
					entryKeys = append(entryKeys, eb.String())
				}
			}
		}
		sort.Strings(entryKeys)
		var b strings.Builder
		fmt.Fprintf(&b, "res_sagg:%s(", canonicalQueryValueKey(n.EmptyVal))
		for i, oe := range n.OuterExprs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(oe, normIdent))
		}
		b.WriteString(":[")
		for i, ek := range entryKeys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(ek)
		}
		b.WriteString("])")
		return b.String()
	default:
		return fmt.Sprintf("%T:%p", e, e)
	}
}

func canonicalQueryValueKey(v query.Value) string {
	switch v.Kind {
	case query.KindNull, query.KindMissing:
		return fmt.Sprintf("%d", v.Kind)
	case query.KindBool:
		return fmt.Sprintf("%d:%v", v.Kind, v.Bool)
	case query.KindInt64:
		return fmt.Sprintf("%d:%d", v.Kind, v.I64)
	case query.KindUint64:
		return fmt.Sprintf("%d:%d", v.Kind, v.U64)
	case query.KindFloat64:
		return fmt.Sprintf("%d:%g", v.Kind, v.F64)
	case query.KindArray:
		var b strings.Builder
		fmt.Fprintf(&b, "%d:[", v.Kind)
		for i, elem := range v.Elems {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(canonicalQueryValueKey(elem))
		}
		b.WriteByte(']')
		return b.String()
	case query.KindObject:
		pairs := make([]string, 0, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			k := v.Elems[i].AsString()
			pairs = append(pairs, fmt.Sprintf("%d:%s=%s", len(k), k, canonicalQueryValueKey(v.Elems[i+1])))
		}
		var b strings.Builder
		fmt.Fprintf(&b, "%d:{", v.Kind)
		for i, p := range pairs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(p)
		}
		b.WriteByte('}')
		return b.String()
	default:
		return fmt.Sprintf("%d:%d:%d:%x", v.Kind, v.I64, v.U64, v.Bytes)
	}
}

func exprContainsVectorDistance(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		if n.Name == "VECTOR_DISTANCE" {
			return true
		}
		for _, a := range n.Args {
			if exprContainsVectorDistance(a) {
				return true
			}
		}
	case *BinaryExpr:
		return exprContainsVectorDistance(n.Left) || exprContainsVectorDistance(n.Right)
	case *UnaryExpr:
		return exprContainsVectorDistance(n.Child)
	case *CastExpr:
		return exprContainsVectorDistance(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprContainsVectorDistance(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprContainsVectorDistance(n.Target) || exprContainsVectorDistance(n.Index)
	case *CaseExpr:
		if exprContainsVectorDistance(n.Operand) || exprContainsVectorDistance(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprContainsVectorDistance(w.Cond) || exprContainsVectorDistance(w.Result) {
				return true
			}
		}
	}
	return false
}

func exprIsScoreRef(e *query.Expr) bool {
	return e != nil && e.Kind == query.ExprFieldRef && e.Path == "_score"
}

func exprIsVectorDistanceOrder(e *query.Expr) bool {
	if e == nil {
		return false
	}
	// Cosine distance lowers to (1.0 - _score); L2/IP lowers to (-_score).
	if e.Kind == query.ExprUnary && e.UnOp == query.OpNeg && exprIsScoreRef(e.Child) {
		return true
	}
	if e.Kind == query.ExprBinary && e.BinOp == query.OpSub &&
		e.Left != nil && e.Left.Kind == query.ExprLiteral && e.Left.Lit.Kind == query.KindFloat64 && e.Left.Lit.F64 == 1.0 &&
		exprIsScoreRef(e.Right) {
		return true
	}
	return false
}

// filterFullyPushed checks that every predicate in a scalar WHERE filter is
// consumed by a pushed index predicate in exp.PushedPredicates with no
// multi-constraint residual on any field (e.g. x >= 2 AND x >= 1).
func filterFullyPushed(e *query.Expr, pushedPredicates []string) bool {
	if e == nil {
		return true
	}
	pushedEq := make(map[string]bool, len(pushedPredicates))
	pushedIn := make(map[string]bool, len(pushedPredicates))
	pushedRange := make(map[string]bool, len(pushedPredicates))
	for _, p := range pushedPredicates {
		parts := strings.Fields(p)
		if len(parts) < 2 {
			continue
		}
		switch parts[1] {
		case "=", "==":
			pushedEq[parts[0]] = true
		case "IN":
			pushedIn[parts[0]] = true
		case "RANGE":
			pushedRange[parts[0]] = true
		}
	}
	type fieldCounts struct {
		eq, in, lower, upper int
	}
	counts := make(map[string]*fieldCounts)
	getCounts := func(f string) *fieldCounts {
		fc := counts[f]
		if fc == nil {
			fc = &fieldCounts{}
			counts[f] = fc
		}
		return fc
	}
	var check func(ex *query.Expr) bool
	check = func(ex *query.Expr) bool {
		if ex == nil {
			return true
		}
		switch ex.Kind {
		case query.ExprBinary:
			switch ex.BinOp {
			case query.OpAnd:
				return check(ex.Left) && check(ex.Right)
			case query.OpEq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
				var field string
				op := ex.BinOp
				if ex.Left != nil && ex.Left.Kind == query.ExprFieldRef && ex.Right != nil && (ex.Right.Kind == query.ExprLiteral || ex.Right.Kind == query.ExprParamRef) {
					field = ex.Left.Path
				} else if ex.Right != nil && ex.Right.Kind == query.ExprFieldRef && ex.Left != nil && (ex.Left.Kind == query.ExprLiteral || ex.Left.Kind == query.ExprParamRef) {
					field = ex.Right.Path
					switch op {
					case query.OpLt:
						op = query.OpGt
					case query.OpLte:
						op = query.OpGte
					case query.OpGt:
						op = query.OpLt
					case query.OpGte:
						op = query.OpLte
					}
				} else {
					return false
				}
				fc := getCounts(field)
				switch op {
				case query.OpEq:
					fc.eq++
					return pushedEq[field]
				case query.OpGt, query.OpGte:
					fc.lower++
					return pushedRange[field]
				case query.OpLt, query.OpLte:
					fc.upper++
					return pushedRange[field]
				}
				return false
			default:
				return false
			}
		case query.ExprInList:
			if ex.Negated || ex.Child == nil || ex.Child.Kind != query.ExprFieldRef {
				return false
			}
			fc := getCounts(ex.Child.Path)
			fc.in++
			return pushedIn[ex.Child.Path]
		default:
			return false
		}
	}
	if !check(e) {
		return false
	}
	for _, fc := range counts {
		// Reject multiple equality/IN constraints, duplicate lower/upper bounds,
		// or mixed equality/IN with range on the same field (all leave residuals).
		if fc.eq > 1 || fc.in > 1 || fc.lower > 1 || fc.upper > 1 {
			return false
		}
		if (fc.eq > 0 && fc.in > 0) || ((fc.eq > 0 || fc.in > 0) && (fc.lower > 0 || fc.upper > 0)) {
			return false
		}
	}
	return true
}

func isLoweredDocBackedExpr(qe *query.Expr, groupKeyNames map[string]query.NamedExpr) bool {
	if qe == nil {
		return false
	}
	switch qe.Kind {
	case query.ExprFieldRef:
		if groupKeyNames != nil {
			for _, gk := range groupKeyNames {
				if gk.Name == qe.Path {
					return isLoweredDocBackedExpr(gk.Expr, nil)
				}
			}
		}
		return true
	case query.ExprFunc:
		return strings.EqualFold(qe.FuncName, "JSON_EXTRACT_KEYS_STRICT")
	default:
		return false
	}
}

func (c *selectCompiler) registerSelectAlias(alias string, expr *query.Expr, isVecDist bool) {
	if alias == "" {
		return
	}
	if _, exists := c.aliasToExpr[alias]; exists {
		if c.ambiguousSelectAlias == nil {
			c.ambiguousSelectAlias = make(map[string]bool)
		}
		c.ambiguousSelectAlias[alias] = true
		return
	}
	c.aliasToExpr[alias] = expr
	if isVecDist {
		if c.aliasIsVecDist == nil {
			c.aliasIsVecDist = make(map[string]bool)
		}
		c.aliasIsVecDist[alias] = true
	}
}

func (c *selectCompiler) collectReferencedInputCols(e Expr, out map[string]bool) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		p := c.stripPrimaryPrefix(n.Path())
		if dot := strings.IndexByte(p, '.'); dot > 0 {
			out[p[:dot]] = true
		} else if p != "" {
			out[p] = true
		}
	case *JSONPathExpr:
		c.collectReferencedInputCols(n.Target, out)
	case *BinaryExpr:
		c.collectReferencedInputCols(n.Left, out)
		c.collectReferencedInputCols(n.Right, out)
	case *UnaryExpr:
		c.collectReferencedInputCols(n.Child, out)
	case *InExpr:
		c.collectReferencedInputCols(n.Child, out)
		for _, v := range n.List {
			c.collectReferencedInputCols(v, out)
		}
	case *BetweenExpr:
		c.collectReferencedInputCols(n.Child, out)
		c.collectReferencedInputCols(n.Low, out)
		c.collectReferencedInputCols(n.High, out)
	case *LikeExpr:
		c.collectReferencedInputCols(n.Child, out)
	case *FuncExpr:
		for _, a := range n.Args {
			c.collectReferencedInputCols(a, out)
		}
	case *CastExpr:
		c.collectReferencedInputCols(n.Expr, out)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			c.collectReferencedInputCols(elem, out)
		}
	case *SubscriptExpr:
		c.collectReferencedInputCols(n.Target, out)
		c.collectReferencedInputCols(n.Index, out)
	case *CaseExpr:
		c.collectReferencedInputCols(n.Operand, out)
		for _, w := range n.Whens {
			c.collectReferencedInputCols(w.Cond, out)
			c.collectReferencedInputCols(w.Result, out)
		}
		c.collectReferencedInputCols(n.Else, out)
	}
}

func ftsCastBaseType(raw string) string {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if lp := strings.IndexByte(upper, '('); lp >= 0 {
		if rp := strings.IndexByte(upper[lp+1:], ')'); rp >= 0 {
			upper = strings.TrimSpace(upper[:lp] + upper[lp+1+rp+1:])
		}
	}
	return upper
}

func isExplicitFTSExpr(e Expr) bool {
	switch n := e.(type) {
	case *CastExpr:
		base := ftsCastBaseType(n.TargetType)
		return base == "TSVECTOR" || base == "TSQUERY"
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "TO_TSVECTOR", "TO_TSQUERY", "PLAINTO_TSQUERY", "PHRASETO_TSQUERY", "WEBSEARCH_TO_TSQUERY":
			return true
		}
	}
	return false
}

// isExplicitTextFTSOperand reports whether e is an explicitly text-typed SQL
// expression (e.g. ::text/::varchar cast or non-FTS string function) that must
// be coerced via to_tsvector/plainto_tsquery on @@ regardless of its content.
func isExplicitTextFTSOperand(e Expr) bool {
	switch n := e.(type) {
	case *CastExpr:
		switch ftsCastBaseType(n.TargetType) {
		case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "BPCHAR", "NAME":
			return true
		}
		return false
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "TO_TSVECTOR", "TO_TSQUERY", "PLAINTO_TSQUERY", "PHRASETO_TSQUERY", "WEBSEARCH_TO_TSQUERY":
			return false
		case "COALESCE", "NULLIF":
			hasText := false
			for _, a := range n.Args {
				if isExplicitFTSExpr(a) {
					return false
				}
				if isExplicitTextFTSOperand(a) {
					hasText = true
				}
			}
			return hasText
		default:
			return true
		}
	case *BinaryExpr:
		if n.Op == query.OpConcat {
			return !isExplicitFTSExpr(n.Left) && !isExplicitFTSExpr(n.Right)
		}
		return false
	case *CaseExpr:
		hasText := false
		for _, w := range n.Whens {
			if isExplicitFTSExpr(w.Result) {
				return false
			}
			if isExplicitTextFTSOperand(w.Result) {
				hasText = true
			}
		}
		if n.Else != nil {
			if isExplicitFTSExpr(n.Else) {
				return false
			}
			if isExplicitTextFTSOperand(n.Else) {
				hasText = true
			}
		}
		return hasText
	default:
		return false
	}
}
