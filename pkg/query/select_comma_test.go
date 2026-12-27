package query

import (
	"strings"
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestTrailingSelectCommaIsRejected(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	for _, sql := range []string{
		"SELECT name, FROM users",
		"SELECT name,",
	} {
		rows, err := engine.ExecuteRows(sql)
		if err == nil || len(rows) != 0 || !strings.Contains(err.Error(), "expected select expression after comma") {
			t.Fatalf("%q returned %d rows, err %v", sql, len(rows), err)
		}
	}

	rows, err := engine.ExecuteRows("SELECT name, age FROM users")
	if err != nil || len(rows) != 4 {
		t.Fatalf("valid select list returned %d rows, err %v", len(rows), err)
	}
}
