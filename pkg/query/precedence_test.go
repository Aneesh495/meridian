package query

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func precedenceEngine() *QueryEngine {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})
	return engine
}

func TestArithmeticPrecedenceBindsMultiplicationFirst(t *testing.T) {
	engine := precedenceEngine()
	rows, err := engine.ExecuteRows("SELECT age * 2 + 1 FROM users")
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{61, 45, 71, 57}
	if len(rows) != len(want) {
		t.Fatalf("got %d rows", len(rows))
	}
	for i, row := range rows {
		if row.Values[0] != want[i] {
			t.Fatalf("row %d: got %v want %d", i, row.Values[0], want[i])
		}
	}

	rows, err = engine.ExecuteRows("SELECT age + 2 * 3 FROM users")
	if err != nil {
		t.Fatal(err)
	}
	want = []int64{36, 28, 41, 34}
	for i, row := range rows {
		if row.Values[0] != want[i] {
			t.Fatalf("add row %d: got %v want %d", i, row.Values[0], want[i])
		}
	}
}

func TestLogicalPrecedenceCombinesComparisons(t *testing.T) {
	engine := precedenceEngine()
	rows, err := engine.ExecuteRows("SELECT name FROM users WHERE age > 25 AND age < 32")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Values[0] != "Alice" || rows[1].Values[0] != "Diana" {
		t.Fatalf("AND rows: %+v", rows)
	}

	rows, err = engine.ExecuteRows("SELECT name FROM users WHERE age < 23 OR age > 34")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Values[0] != "Bob" || rows[1].Values[0] != "Charlie" {
		t.Fatalf("OR rows: %+v", rows)
	}

	rows, err = engine.ExecuteRows("SELECT name FROM users WHERE age > 20 AND age < 30 OR age = 35")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].Values[0] != "Bob" || rows[1].Values[0] != "Charlie" || rows[2].Values[0] != "Diana" {
		t.Fatalf("AND/OR rows: %+v", rows)
	}
}
