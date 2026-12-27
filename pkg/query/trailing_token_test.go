package query

import (
	"strings"
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestTrailingClauseIsRejected(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	for _, sql := range []string{
		"SELECT name FROM users JOIN users",
		"SELECT name FROM users HAVING age > 1",
		"SELECT name FROM users WHERE age > 25 extra",
	} {
		rows, err := engine.ExecuteRows(sql)
		if err == nil || len(rows) != 0 || !strings.Contains(err.Error(), "unexpected token after query") {
			t.Fatalf("%q returned %d rows, err %v", sql, len(rows), err)
		}
	}

	rows, err := engine.ExecuteRows("SELECT name FROM users;")
	if err != nil || len(rows) != 4 {
		t.Fatalf("trailing semicolon returned %d rows, err %v", len(rows), err)
	}
}
