package query

import (
	"strings"
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestExecuteRowsRejectsUnsupportedGrouping(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	scans := 0
	engine.RegisterTable("users", schema, func() Operator {
		scans++
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	rows, err := engine.ExecuteRows("SELECT age FROM users GROUP BY age")
	if len(rows) != 0 || err == nil || !strings.Contains(err.Error(), "GROUP BY is not supported") {
		t.Fatalf("wanted unsupported GROUP BY error; got %d ungrouped rows and %v", len(rows), err)
	}
	if scans != 0 {
		t.Fatalf("unsupported grouped query opened %d scans", scans)
	}

	rows, err = engine.ExecuteRows("SELECT age FROM users")
	if err != nil || len(rows) != 4 || scans != 1 {
		t.Fatalf("ordinary query returned %d rows, %d scans, error %v", len(rows), scans, err)
	}
}
