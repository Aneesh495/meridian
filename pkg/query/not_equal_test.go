package query

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestDiamondNotEqualMatchesBangEqual(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	rows, err := engine.ExecuteRows("SELECT name FROM users WHERE age <> 30")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].Values[0] != "Bob" || rows[1].Values[0] != "Charlie" || rows[2].Values[0] != "Diana" {
		t.Fatalf("age <> 30 returned %+v", rows)
	}

	rows, err = engine.ExecuteRows("SELECT name FROM users WHERE name <> 'Alice'")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].Values[0] != "Bob" {
		t.Fatalf("name <> 'Alice' returned %+v", rows)
	}
}
