package query

import (
	"fmt"
	"strings"
)

// TableProvider creates a scan operator for a named table.
type TableProvider struct {
	Schema  *Schema
	Factory func() Operator
}

// QueryEngine coordinates table registration, SQL parsing, optimization, and physical pipeline execution.
type QueryEngine struct {
	tables map[string]TableProvider
}

// NewQueryEngine creates a new query engine instance.
func NewQueryEngine() *QueryEngine {
	return &QueryEngine{
		tables: make(map[string]TableProvider),
	}
}

// RegisterTable registers a schema and scan operator factory for a table name.
func (qe *QueryEngine) RegisterTable(name string, schema *Schema, factory func() Operator) {
	qe.tables[strings.ToUpper(name)] = TableProvider{
		Schema:  schema,
		Factory: factory,
	}
}

// Execute parses and constructs a physical operator pipeline for a SQL query.
func (qe *QueryEngine) Execute(sql string) (Operator, error) {
	stmt, err := ParseSQL(sql)
	if err != nil {
		return nil, fmt.Errorf("meridian/query: parse error: %w", err)
	}

	if len(stmt.GroupBy) != 0 {
		return nil, fmt.Errorf("meridian/query: GROUP BY is not supported")
	}

	table, ok := qe.tables[strings.ToUpper(stmt.From)]
	if !ok {
		return nil, fmt.Errorf("meridian/query: table not found: %s", stmt.From)
	}

	var op Operator = table.Factory()

	// 1. Resolve column references in WHERE clause
	if stmt.Where != nil {
		resolvedWhere, err := resolveExpr(stmt.Where, table.Schema)
		if err != nil {
			return nil, err
		}
		op = NewFilterOperator(op, resolvedWhere)
	}

	// 2. Resolve projections and aliases
	var projExprs []Expr
	var outFields []Field

	for _, item := range stmt.Items {
		resolved, err := resolveExpr(item.Expr, table.Schema)
		if err != nil {
			return nil, err
		}
		projExprs = append(projExprs, resolved)

		// Infer output field type
		fType := TypeString
		if col, ok := resolved.(*ColumnExpr); ok && col.ColIndex >= 0 {
			fType = table.Schema.Fields[col.ColIndex].Type
		} else if lit, ok := resolved.(*LiteralExpr); ok {
			fType = lit.Type
		}

		outFields = append(outFields, Field{
			Name: item.Alias,
			Type: fType,
		})
	}

	// ORDER BY may name a selected output column or an input column that
	// the select list does not return. Hidden input columns are projected
	// only for the sort and removed afterwards.
	hidden := 0
	type orderRef struct {
		column    string
		direction SortDirection
		outIndex  int
		inputIdx  int
	}
	var orderRefs []orderRef
	if len(stmt.OrderBy) > 0 {
		for _, o := range stmt.OrderBy {
			ref := orderRef{column: o.Column, direction: o.Direction, outIndex: -1, inputIdx: -1}
			for i, f := range outFields {
				if strings.EqualFold(f.Name, o.Column) {
					ref.outIndex = i
					break
				}
			}
			if ref.outIndex < 0 {
				ref.inputIdx = table.Schema.FieldIndex(o.Column)
				if ref.inputIdx < 0 {
					return nil, fmt.Errorf("meridian/query: column %s not found in output", o.Column)
				}
				projExprs = append(projExprs, &ColumnExpr{ColIndex: ref.inputIdx, Name: o.Column})
				outFields = append(outFields, Field{
					Name: o.Column,
					Type: table.Schema.Fields[ref.inputIdx].Type,
				})
				ref.outIndex = len(outFields) - 1
				hidden++
			}
			orderRefs = append(orderRefs, ref)
		}
	}

	outSchema := NewSchema(outFields...)
	visibleCount := len(outFields) - hidden
	op = NewProjectOperator(op, projExprs, outSchema)

	// 3. ORDER BY
	if len(orderRefs) > 0 {
		var sortKeys []SortKey
		for _, o := range orderRefs {
			sortKeys = append(sortKeys, SortKey{
				Expr:      &ColumnExpr{ColIndex: o.outIndex, Name: o.column},
				Direction: o.direction,
			})
		}
		op = NewSortOperator(op, sortKeys)
	}

	if hidden > 0 {
		keep := make([]Expr, visibleCount)
		fields := make([]Field, visibleCount)
		for i := 0; i < visibleCount; i++ {
			keep[i] = &ColumnExpr{ColIndex: i, Name: outFields[i].Name}
			fields[i] = outFields[i]
		}
		outSchema = NewSchema(fields...)
		op = NewProjectOperator(op, keep, outSchema)
	}

	// 4. LIMIT & OFFSET
	// Zero is a row count when explicitly present, not unlimited output.
	if stmt.HasLimit && stmt.Limit == 0 {
		op = NewMemoryScanOperator(outSchema, nil)
	} else if stmt.Limit > 0 || stmt.Offset > 0 {
		op = NewLimitOperator(op, stmt.Limit, stmt.Offset)
	}

	if err := op.Init(); err != nil {
		return nil, err
	}

	return op, nil
}

// ExecuteRows executes SQL and materializes result rows into memory.
func (qe *QueryEngine) ExecuteRows(sql string) ([]Row, error) {
	op, err := qe.Execute(sql)
	if err != nil {
		return nil, err
	}
	defer op.Close()

	var rows []Row

	for {
		chunk, err := op.Next()
		if err != nil {
			return nil, err
		}
		if chunk == nil {
			break
		}

		for r := 0; r < chunk.NumRows(); r++ {
			vals := make([]any, chunk.NumCols())
			for c := 0; c < chunk.NumCols(); c++ {
				vals[c] = extractVectorValue(chunk.Column(c), r)
			}
			rows = append(rows, Row{Values: vals})
		}
	}

	return rows, nil
}

func resolveExpr(expr Expr, schema *Schema) (Expr, error) {
	if col, ok := expr.(*ColumnExpr); ok {
		idx := schema.FieldIndex(col.Name)
		if idx < 0 {
			return nil, fmt.Errorf("column '%s' not found in schema", col.Name)
		}
		return &ColumnExpr{ColIndex: idx, Name: col.Name}, nil
	}

	if un, ok := expr.(*UnaryExpr); ok {
		inner, err := resolveExpr(un.Expr, schema)
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: un.Op, Expr: inner}, nil
	}

	if bin, ok := expr.(*BinaryExpr); ok {
		left, err := resolveExpr(bin.Left, schema)
		if err != nil {
			return nil, err
		}
		right, err := resolveExpr(bin.Right, schema)
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{
			Left:  left,
			Op:    bin.Op,
			Right: right,
		}, nil
	}

	return expr, nil
}
