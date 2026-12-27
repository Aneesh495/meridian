package query

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestOrderByInputColumnNotSelected(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	rows, err := engine.ExecuteRows("SELECT name FROM users ORDER BY age DESC")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"Charlie", "Alice", "Diana", "Bob"}
	if len(rows) != len(want) {
		t.Fatalf("got %d rows: %+v", len(rows), rows)
	}
	for i, name := range want {
		if len(rows[i].Values) != 1 || rows[i].Values[0] != name {
			t.Fatalf("row %d = %+v, want %s", i, rows[i].Values, name)
		}
	}

	rows, err = engine.ExecuteRows("SELECT name FROM users ORDER BY age DESC LIMIT 2")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Values[0] != "Charlie" || rows[1].Values[0] != "Alice" {
		t.Fatalf("limited rows: %+v", rows)
	}
}
