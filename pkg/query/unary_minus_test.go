package query

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestUnaryMinusNegatesNumbers(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	rows, err := engine.ExecuteRows("SELECT -age FROM users")
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{-30, -22, -35, -28}
	if len(rows) != len(want) {
		t.Fatalf("got %d rows", len(rows))
	}
	for i, row := range rows {
		if row.Values[0] != want[i] {
			t.Fatalf("row %d = %v, want %d", i, row.Values[0], want[i])
		}
	}

	rows, err = engine.ExecuteRows("SELECT name FROM users WHERE age > -1")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("age > -1 returned %d rows", len(rows))
	}

	rows, err = engine.ExecuteRows("SELECT -age * 2 FROM users")
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].Values[0] != int64(-60) {
		t.Fatalf("-age * 2 = %v, want -60", rows[0].Values[0])
	}
}
