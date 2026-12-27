package query

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestNotPredicateNegatesComparison(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	rows, err := engine.ExecuteRows("SELECT name FROM users WHERE NOT age > 30")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].Values[0] != "Alice" || rows[1].Values[0] != "Bob" || rows[2].Values[0] != "Diana" {
		t.Fatalf("NOT age > 30 returned %+v", rows)
	}

	rows, err = engine.ExecuteRows("SELECT name FROM users WHERE NOT (age > 30)")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].Values[0] != "Alice" {
		t.Fatalf("NOT (age > 30) returned %+v", rows)
	}
}
