package query

import (
	"slices"
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func nullableTestScan(t *testing.T, name string, values ...any) *MemoryScanOperator {
	t.Helper()
	v := stream.NewInt64Vector(len(values))
	for _, value := range values {
		appendValueToVector(v, value)
	}
	chunk, err := stream.NewChunk(stream.Schema{Fields: []stream.Field{
		{Name: name, Type: stream.TypeInt64},
	}}, []stream.Vector{v})
	if err != nil {
		t.Fatal(err)
	}
	return NewMemoryScanOperator(NewSchema(Field{Name: name, Type: TypeInt64}), []*stream.Chunk{chunk})
}

func assertQueryColumns(t *testing.T, op Operator, want ...[]any) {
	t.Helper()
	if err := op.Init(); err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	chunk, err := op.Next()
	if err != nil {
		t.Fatal(err)
	}
	if chunk == nil || chunk.NumRows() != len(want[0]) || chunk.NumCols() != len(want) {
		t.Fatalf("unexpected chunk shape: %v", chunk)
	}
	for col, expected := range want {
		got := make([]any, chunk.NumRows())
		for row := range got {
			got[row] = extractVectorValue(chunk.Column(col), row)
		}
		if !slices.Equal(got, expected) {
			t.Errorf("column %d: got %v; want %v", col, got, expected)
		}
	}
}

func TestSortPreservesNullRows(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first bool
		want  []any
	}{
		{"nulls first", true, []any{nil, int64(1), int64(3)}},
		{"nulls last", false, []any{int64(1), int64(3), nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan := nullableTestScan(t, "score", int64(3), nil, int64(1))
			op := NewSortOperator(scan, []SortKey{{
				Expr: &ColumnExpr{ColIndex: 0, Name: "score"}, NullsFirst: tc.first,
			}})
			assertQueryColumns(t, op, tc.want)
		})
	}
}

func TestLeftJoinPreservesUnmatchedRows(t *testing.T) {
	build := nullableTestScan(t, "build_id", int64(2), int64(4))
	probe := nullableTestScan(t, "probe_id", int64(1), int64(2), nil, int64(4), int64(9))
	op := NewHashJoinOperator(build, probe,
		&ColumnExpr{ColIndex: 0, Name: "build_id"},
		&ColumnExpr{ColIndex: 0, Name: "probe_id"},
		LeftJoin, NewSchema(Field{Name: "build_id", Type: TypeInt64}, Field{Name: "probe_id", Type: TypeInt64}),
	)
	assertQueryColumns(t, op,
		[]any{nil, int64(2), nil, int64(4), nil},
		[]any{int64(1), int64(2), nil, int64(4), int64(9)},
	)
}
